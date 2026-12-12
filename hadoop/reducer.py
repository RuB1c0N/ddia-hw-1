import sys
from itertools import groupby


rows = (line.split('\t') for line in sys.stdin)
for kind, group in groupby(rows, key=lambda row: row[0]):
    count = 0
    total = 0
    for _, size, amount in group:
        count += int(size)
        total += int(amount)
    sys.stdout.write('%s\t%d\t%d\n' % (kind, count, total))
