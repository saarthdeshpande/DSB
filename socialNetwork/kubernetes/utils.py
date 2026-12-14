import re

def interval_string_to_seconds(input: str) -> int:
    SUFFIX_MULTIPLES = {
        'h': 60 * 60,
        'm': 60,
        's': 1
    }
    total = 0
    pattern = re.compile(r'(\d+)([hms])')
    for match in pattern.finditer(input):
        amount = int(match.group(1))
        suffix = match.group(2)
        multiple = SUFFIX_MULTIPLES[suffix]
        total += amount * multiple
    return total

VPA_COLUMNS = ["cpu_request", "memory_request"]

def parse_vpa_output(parts):
    """Parse a "NAME CPU MEM AGE" line from record_vpa_numbers."""
    if len(parts) != 4:
        return None

    _, cpu, mem, age = parts

    def num(value):
        return None if value == "-" else float(re.sub(r"[A-Za-z]+$", "", value))

    return {"cpu_request": num(cpu), "memory_request": num(mem)}, age