import sys

with open('main.py', 'r', encoding='utf-8-sig') as f:
    lines = f.readlines()

# Find the first Activity Feed Endpoint comment
remove_start = None
for i, line in enumerate(lines):
    if 'Activity Feed Endpoint' in line:
        remove_start = i
        break

if remove_start is None:
    print("No misplaced endpoint found")
    sys.exit(0)

# Find the end - look for next blank line + something that's not part of endpoint
remove_end = remove_start
for i in range(remove_start + 1, len(lines)):
    stripped = lines[i].strip()
    if stripped == '' and i > remove_start + 1:
        # Check if next non-blank line is not part of endpoint
        next_content = None
        for j in range(i + 1, min(i + 5, len(lines))):
            if lines[j].strip():
                next_content = lines[j].strip()
                break
        if next_content is None or not next_content.startswith('async def api_bot'):
            remove_end = i + 1
            break
    elif 'global_state.get_activities' in stripped:
        remove_end = i + 1
        break

print(f"Removing lines {remove_start+1} to {remove_end}")
for i in range(remove_start, min(remove_end, remove_start + 10)):
    sys.stdout.buffer.write(f"  {i+1}: ".encode('ascii'))
    sys.stdout.buffer.write(lines[i].encode('utf-8', errors='replace'))
    sys.stdout.buffer.write(b'\n')

lines = lines[:remove_start] + lines[remove_end:]

with open('main.py', 'w', encoding='utf-8') as f:
    f.writelines(lines)

print("Fixed main.py")
