import argparse
import json
import glob
import logging
import os
import re
import shlex
import subprocess
import threading
import time
import yaml

from utils import interval_string_to_seconds

logging.basicConfig(level=logging.INFO)

vpa_config_file = "vpa_config.yaml"
# wrk2file_path = "../wrk2/scripts/social-network/compose-post-gpt.lua"
locustfile_path = "./locustfile.py"
locust_venv = "./venv/bin"
frontend_ip = subprocess.check_output(
    "kubectl get nodes -l node-role.kubernetes.io/control-plane "
    "-o jsonpath='{.items[0].status.addresses[?(@.type==\"InternalIP\")].address}'",
    shell=True, text=True).strip() + ":32000"

DEF_all = {"req": {"cpu": "500m", "memory": "128Mi"},
           "lim": {"cpu": "1000m", "memory": "256Mi"}}

microservices = []

class LiteralDumper(yaml.SafeDumper):
    pass

def str_presenter(dumper, data):
    # Use block style for multi-line strings
    if "\n" in data:
        return dumper.represent_scalar("tag:yaml.org,2002:str", data, style="|")
    return dumper.represent_scalar("tag:yaml.org,2002:str", data)

LiteralDumper.add_representer(str, str_presenter)
LiteralDumper.ignore_aliases = lambda *args: True

yaml_width = 4096


def create_vpa_yaml(args, manifest_file="manifest.yaml"):
    global microservices

    # (min_cpu, max_cpu, min_mem, max_mem)
    service_vpa_bounds = {
        "nginx-thrift":           ("2000m", "4000m", "128Mi", "512Mi"),
        "compose-post-service":   ("1000m", "3000m", "128Mi", "512Mi"),
        "home-timeline-service":  ("1000m", "3000m", "128Mi", "512Mi"),
        "user-timeline-service":  ("1000m", "3000m", "128Mi", "512Mi"),
        "post-storage-service":   ("1000m", "3000m", "128Mi", "512Mi"),
        "social-graph-service":   ("500m",  "2000m", "128Mi", "512Mi"),
        "user-service":           ("500m",  "2000m", "128Mi", "512Mi"),
        "text-service":           ("500m",  "2000m", "128Mi", "512Mi"),
        "user-mention-service":   ("500m",  "2000m", "128Mi", "512Mi"),
        "url-shorten-service":    ("500m",  "2000m", "128Mi", "512Mi"),
        "unique-id-service":      ("250m",  "1000m", "128Mi", "512Mi"),
        "media-service":          ("250m",  "1000m", "128Mi", "512Mi"),
        "home-timeline-redis":    ("500m",  "1500m", "512Mi", "4Gi"),
        "user-timeline-redis":    ("300m",  "1500m", "256Mi", "2Gi"),
        "social-graph-redis":     ("300m",  "1500m", "128Mi", "512Mi"),
        "post-storage-memcached": ("500m",  "2000m", "128Mi", "512Mi"),
        "user-memcached":         ("300m",  "1000m", "128Mi", "512Mi"),
        "url-shorten-memcached":  ("250m",  "1000m", "128Mi", "512Mi"),
        "media-memcached":        ("100m",  "500m",  "128Mi", "512Mi"),
        "media-frontend":         ("100m",  "500m",  "128Mi", "512Mi"),
    }
    default_vpa_bounds = ("250m", "1000m", "128Mi", "512Mi")

    # Stateful / infra components we DON'T want VPAs on.
    VPA_SKIP_KEYWORDS = (
        "mongodb",     # all the user/url/post/social-graph/user-timeline mongodb backends
        "mongos",      # sharded routers, if present
        "configsvr",   # mongo config servers
        "jaeger",      # tracing infra
        "prometheus",  # monitoring stack
    )

    controlled = [r for r, on in (("cpu", getattr(args, "cpu", False)),
                                  ("memory", getattr(args, "memory", False))) if on]

    all_configs = []

    for folder in os.listdir("."):
        if folder == "scripts":
            continue

        for fn in glob.glob(f"{folder}/*.yaml"):
            with open(fn) as f:
                docs = list(yaml.safe_load_all(f))

            # We still skip mongodb deployments entirely here (no VPA + no mass-editing resources)
            if fn.endswith("deployment.yaml") and "mongodb" not in fn:
                for d in docs:
                    if not (isinstance(d, dict) and d.get("kind") == "Deployment"):
                        continue

                    spec = (
                        ((d.get("spec") or {}).get("template") or {}).get("spec")
                        or {}
                    )

                    name = (
                        d.get("metadata", {}).get("labels", {}).get("service")
                        or d.get("metadata", {}).get("name")
                    )
                    if not name:
                        continue

                    # Decide default resources: caches can use the same baseline for now.
                    DEF = DEF_all

                    # Ensure every container has resource requests/limits
                    for k in ("containers", "initContainers"):
                        for c in spec.get(k, []) or []:
                            r = c.setdefault("resources", {})
                            rq = r.setdefault("requests", {})
                            lm = r.setdefault("limits", {})

                            rq.setdefault("cpu", DEF["req"]["cpu"])
                            rq.setdefault("memory", DEF["req"]["memory"])
                            lm.setdefault("cpu", DEF["lim"]["cpu"])
                            lm.setdefault("memory", DEF["lim"]["memory"])

                    # Do not attach VPA to stateful/infra components
                    if any(kw in name for kw in VPA_SKIP_KEYWORDS):
                        continue

                    microservices.append(name)

                    if controlled:
                        min_cpu, max_cpu, min_mem, max_mem = service_vpa_bounds.get(name, default_vpa_bounds)

                        docs.append(
                            {
                                "apiVersion": "autoscaling.k8s.io/v1",
                                "kind": "VerticalPodAutoscaler",
                                "metadata": {"name": name},
                                "spec": {
                                    "targetRef": {
                                        "apiVersion": "apps/v1",
                                        "kind": "Deployment",
                                        "name": name,
                                    },
                                    "updatePolicy": {
                                        "updateMode": "InPlaceOrRecreate",
                                        "minReplicas": 1,
                                    },
                                    "resourcePolicy": {
                                        "containerPolicies": [
                                            {
                                                "containerName": "*",
                                                "controlledResources": controlled,
                                                "controlledValues": "RequestsAndLimits",
                                                "minAllowed": {"cpu": min_cpu, "memory": min_mem},
                                                "maxAllowed": {"cpu": max_cpu, "memory": max_mem},
                                            },
                                        ]
                                    },
                                },
                            }
                        )

            all_configs.extend(docs)

    with open(vpa_config_file, "w") as f:
        yaml.dump_all(
            all_configs,
            f,
            default_flow_style=False,
            Dumper=LiteralDumper,
            width=yaml_width,
        )

# def create_hpa_yaml(args):
#     global microservices
#     metrics = []
#     if args.cpu is True:
#         metrics += [
#             {
#                 'type': 'Resource',
#                 'resource': {
#                     'name': 'cpu',
#                     'target': {
#                         'type': 'Utilization',
#                         'averageUtilization': 50
#                     }
#                 }
#             }
#         ]
#     if args.memory is True:
#         metrics += [
#             {
#                 'type': 'Resource',
#                 'resource': {
#                     'name': 'memory',
#                     'target': {
#                         'type': 'Utilization',
#                         'averageUtilization': 50
#                     }
#                 }
#             }
#         ]
#
#     # Read YAML file
#     all_configs = []
#     for folderName in os.listdir('.'):
#         if folderName != 'scripts':
#             for fileName in glob.glob(folderName + "/*.yaml"):
#                 with open(fileName, 'r') as file:
#                     current_config = list(yaml.safe_load_all(file))
#                     all_configs += current_config
#                     if len(metrics) > 0 and fileName.endswith('deployment.yaml') and 'mongodb' not in fileName:
#                         # microservice = fileName.split('/')[1].split('-deployment.yaml')[0]
#                         microservice = current_config[0]['metadata']['labels']['service']
#                         microservices.append(microservice)
#                         pMin, pMax = 1, 10
#                         additional_config = {
#                             'apiVersion': 'autoscaling/v2',
#                             'kind': 'HorizontalPodAutoscaler',
#                             'metadata': {
#                                 'name': microservice
#                             },
#                             'spec': {
#                                 'scaleTargetRef': {
#                                     'apiVersion': 'apps/v1',
#                                     'kind': 'Deployment',
#                                     'name': microservice
#                                 },
#                                 'minReplicas': pMin,
#                                 'maxReplicas': pMax,
#                                 'metrics': metrics
#                             }
#                         }
#                         all_configs += [additional_config]
#
#     with open(hpa_config_file, 'w') as file:
#         yaml.dump_all(
#             all_configs,
#             file,
#             default_flow_style=False,
#             Dumper=LiteralDumper,
#             width=yaml_width
#         )


def parse_quantity(quantity):
    """Parse a Kubernetes CPU or memory quantity into its raw value."""
    if not quantity:
        return 0

    if quantity.endswith('m'):
        return int(quantity[:-1])

    multipliers = {
        'k': 1000,
        'M': 1000 ** 2,
        'G': 1000 ** 3,
        'Ki': 1024,
        'Mi': 1024 ** 2,
        'Gi': 1024 ** 3,
        'Ti': 1024 ** 4,
    }
    for suffix, multiplier in multipliers.items():
        if quantity.endswith(suffix):
            return int(float(quantity[:-len(suffix)]) * multiplier)

    return int(quantity)


def to_millicores(quantity):
    quantity = str(quantity)
    return float(quantity[:-1]) if quantity.endswith('m') else float(quantity) * 1000


def get_k8s_metrics(microservice):
    age = "<none>"
    res = subprocess.run(f"kubectl get pods -l app={microservice} -o json",
                         shell=True, capture_output=True, text=True)

    cpu_req, mem_req, req_pods = 0, 0, 0
    if res.returncode == 0 and res.stdout.strip():
        for pod in json.loads(res.stdout).get("items", []):
            if pod.get("status", {}).get("phase") != "Running":
                continue
            req_pods += 1
            # status holds the applied requests (spec may differ during a resize)
            applied = {cs["name"]: (cs.get("resources") or {}).get("requests")
                       for cs in pod.get("status", {}).get("containerStatuses", []) or []}
            for c in pod["spec"]["containers"]:
                rq = applied.get(c["name"]) or (c.get("resources") or {}).get("requests") or {}
                cpu_req += to_millicores(rq.get("cpu", 0))
                mem_req += parse_quantity(rq.get("memory", "0"))

    cpu = f"{int(cpu_req / req_pods)}m" if req_pods else "-"
    mem = f"{int(mem_req / req_pods / 1024 ** 2)}Mi" if req_pods else "-"
    return f"{microservice} {cpu} {mem} {age}"


def record_vpa_numbers(microservice, metric, duration):
    start_time = time.time()
    duration_in_seconds = interval_string_to_seconds(duration)
    output_filename = f"{metric}/{microservice}.txt"

    try:
        with open(output_filename, "w") as hpa_output_file:
            hpa_output_file.write("NAME CPU MEM AGE\n")
            while time.time() - start_time < duration_in_seconds:
                line = get_k8s_metrics(microservice)
                if line:
                    if line.endswith("<none>"):
                        elapsed = int(time.time() - start_time)
                        m, s = divmod(elapsed, 60)
                        computed_age = f"{m}m{s}s" if m else f"{s}s"
                        line = line[:-len("<none>")] + computed_age
                    hpa_output_file.write(line)
                    hpa_output_file.write("\n")
                    hpa_output_file.flush()
                time.sleep(15)

        if os.path.exists(output_filename) and os.stat(output_filename).st_size == 0:
            os.remove(output_filename)
            logging.info(f"Removed empty file for {microservice}")

        logging.info(f"Completed VPA monitoring for {microservice}")
    except Exception as e:
        logging.error(f"Error monitoring VPA for {microservice}: {str(e)}")

def main():
    global microservices

    parser = argparse.ArgumentParser()
    parser.add_argument("-c", "--cpu", default=False, action='store_true')
    parser.add_argument("-m", "--memory", default=False, action='store_true')
    parser.add_argument("-e", "--erlang", default=False, action='store_true')
    parser.add_argument("-r", "--realtime", default=False, action='store_true')
    parser.add_argument("-t", "--time", default="10m")

    args = parser.parse_args()
    create_vpa_yaml(args)

    metric = "cpu_memory_"

    hpaApplyCmd = f"kubectl apply -f {vpa_config_file}"
    hpaApplyProcess = subprocess.Popen(hpaApplyCmd, shell=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                       text=True)

    print("Applied app config. Sleeping for 60s while resources provisioned.")
    time.sleep(60)
    if not os.path.exists(metric):
        os.makedirs(metric)
    # portFwdCmd = "kubectl port-forward svc/nginx-thrift 32000:8080"
    # print("Enabling port forwarding.")
    # portFwdProcess = subprocess.Popen(portFwdCmd, shell=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
    #                                   close_fds=True)
    # time.sleep(5)
    # print("Enabled port forwarding.")
    print("Collecting VPA data.")

    threads = []
    for hpa in microservices:
        thread = threading.Thread(target=record_vpa_numbers, args=(hpa, metric, args.time))
        # thread.start()
        threads.append(thread)
    # print("Starting HPA threads.")
    # for thread in threads:
    #     thread.start()
    #
    # for i, thread in enumerate(threads):
    #     logging.info(f"Waiting for thread {i + 1}/{len(threads)} to complete")
    #     thread.join(timeout=interval_string_to_seconds(args.time) + 90)
    #     logging.info(f"Thread {i + 1}/{len(threads)} completed")
    # wrk2Process = None
    locustProcess = None
    if args.erlang is False:
        flags = "--headless"
    else:
        flags = "--autostart --web-port 8090"
    flags += f" -u 1000 -r 100 -t {args.time} -d {metric}"
    if args.realtime is True:
        flags += " --realtime"
    try:
        # wrk2Cmd = f"/usr/local/bin/wrk -t4 -c100 -d{args.time} -R500 -s {wrk2file_path} http://{frontend_ip} -- {metric}"
        # print("Applying wrk. Sleeping for 15s.")
        # # TODO: configure number of threads and T* number of rps entries
        # command = shlex.split(f'wrk -t1 -c200 -d{args.time} -R500 -s {wrk2file_path} http://{frontend_ip}')
        # wrk2Process = subprocess.Popen(command, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        locustCmd = f"-f {locustfile_path} --host=http://{frontend_ip} {flags}"
        logging.info("Applying locust.")
        command = [locust_venv + "/python", locust_venv + "/locust"] + shlex.split(locustCmd)
        locustProcess = subprocess.Popen(command, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        logging.info("Locust process completed. Sleeping until load builds up.")
        for thread in threads:
            thread.start()
        stdout, stderr = locustProcess.communicate(timeout=interval_string_to_seconds(args.time) + 90)
        print("STDOUT: ", stdout)
        print("STDERR: ", stderr)
    except subprocess.TimeoutExpired:
        logging.error("Wrk process timed out")
    finally:
        # Wait for all threads to complete
        for i, thread in enumerate(threads):
            logging.info(f"Waiting for thread {i + 1}/{len(threads)} to complete")
            thread.join()
            logging.info(f"Thread {i + 1}/{len(threads)} completed")

        # logging.info("Stopping port forwarding.")
        # portFwdProcess.kill()
        # logging.info("Stopped port forwarding.")

        logging.info("Deleting app config.")
        hpaDeleteCmd = f"kubectl delete -f {vpa_config_file}"
        hpaDeleteProcess = subprocess.Popen(hpaDeleteCmd, shell=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)

        stdout, stderr = hpaDeleteProcess.communicate()

        if hpaDeleteProcess.returncode == 0:
            logging.info("VPA config deleted successfully")
        else:
            logging.error(f"Error deleting VPA config: {stderr}")

        # Clear VPA history so it doesn't seed the next run
        logging.info("Clearing VPA history.")
        subprocess.run("kubectl delete verticalpodautoscalercheckpoints --all", shell=True)
        subprocess.run("kubectl -n kube-system rollout restart deploy/vpa-recommender && "
                       "kubectl -n kube-system rollout status deploy/vpa-recommender --timeout=120s", shell=True)

if __name__ == "__main__":
    main()
