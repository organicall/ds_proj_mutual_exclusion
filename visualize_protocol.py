import re

input_file = "protocol.log"
output_file = "diagram.mmd"

pattern = re.compile(r"\[P(\d+).*\]\s+(.*)")

with open(input_file) as f:
    lines = f.readlines()

sequence = ["sequenceDiagram"]

for line in lines:
    match = pattern.match(line.strip())
    if not match:
        continue
    pid, msg = match.groups()
    if "Sending token" in msg and "P" in msg:
        dest = re.findall(r"P(\d+)", msg)[0]
        sequence.append(f"    participant P{pid}")
        sequence.append(f"    participant P{dest}")
        sequence.append(f"    P{pid}->>P{dest}: Token")
    elif "Declaring SESSION" in msg:
        sess = re.findall(r"SESSION (\d+)", msg)
        if sess:
            sequence.append(f"    note over P{pid}: Declares Session {sess[0]}")
    elif "ENTERED CS" in msg:
        sequence.append(f"    note over P{pid}: In CS")

with open(output_file, "w") as f:
    f.write("\n".join(sequence))

print("✅ Generated diagram.mmd — open it at https://mermaid.live to view.")
