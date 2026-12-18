"""Reference planner for Chapter 10 (Section 10.5.1 steps 1-3; Section 10.5.2 contract).

Plain Python: no Spark import, no file access, no printing, no globals; integer
arithmetic only. A prediction of Spark 4.1.1's read partitions for splittable files.
"""


def min_partitions(conf, default_parallelism):
    """spark.sql.files.minPartitionNum if set, else spark.sql.leafNodeDefaultParallelism
    if set, else the session's defaultParallelism."""
    value = conf.get("spark.sql.files.minPartitionNum")
    if value is not None:
        return int(value)
    value = conf.get("spark.sql.leafNodeDefaultParallelism")
    if value is not None:
        return int(value)
    return default_parallelism


def split_size(file_sizes, max_partition_bytes, open_cost, min_partitions):
    """Step 1: min(maxPartitionBytes, max(openCost, total // minPartitions)),
    total = sum of (size + openCost) over all files."""
    total = sum(size + open_cost for size in file_sizes)
    return min(max_partition_bytes, max(open_cost, total // min_partitions))


def plan_partitions(files, max_partition_bytes, open_cost, min_partitions):
    """Steps 2 and 3: cut each file at multiples of the split, sort the pieces by length
    (largest first, stable), pack them next-fit charging length + openCost per piece."""
    split = split_size([size for _, size in files], max_partition_bytes, open_cost, min_partitions)
    pieces = []
    for name, size in files:
        start = 0
        while start < size:
            pieces.append((name, start, min(split, size - start)))
            start += split
    pieces = sorted(pieces, key=lambda piece: -piece[2])
    partitions, current, total = [], [], 0
    for piece in pieces:
        if current and total + piece[2] > split:
            partitions.append(current)
            current, total = [], 0
        current.append(piece)
        total += piece[2] + open_cost
    if current:
        partitions.append(current)
    return partitions
