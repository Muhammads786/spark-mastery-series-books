"""Chapter 27 module: one report under four sets of settings, and the facts that say which plan ran.

Reference module for b1-hx-ch27-ex01 (spec v2), chapter Section 27.5.9: ten names.
No Spark action, no write, no Python UDF. initial_facts, final_nodes, is_final, aqe_reads and scan_stage are plain
Python over strings and parsed JSON and do not use Spark.
"""
import re

from joins import consent_report
from plans import metric_int

SESSION_SETTINGS = {"spark.sql.adaptive.enabled": "false", "spark.sql.shuffle.partitions": "200",
                    "spark.sql.autoBroadcastJoinThreshold": "-1", "spark.shuffle.compress": "false"}
# Section 27.3: every form sets all ten settings, as strings, so no setting leaks from one form into the next.
FORMS = {
    "static": {
        "spark.sql.adaptive.enabled": "false",
        "spark.sql.shuffle.partitions": "200",
        "spark.sql.autoBroadcastJoinThreshold": "-1",
        "spark.sql.adaptive.autoBroadcastJoinThreshold": "-1",
        "spark.sql.adaptive.coalescePartitions.enabled": "true",
        "spark.sql.adaptive.skewJoin.enabled": "true",
        "spark.sql.adaptive.skewJoin.skewedPartitionFactor": "5.0",
        "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes": "256MB",
        "spark.sql.adaptive.advisoryPartitionSizeInBytes": "64MB",
        "spark.sql.files.maxPartitionBytes": "128MB",
    },
    "aqe": {
        "spark.sql.adaptive.enabled": "true",
        "spark.sql.shuffle.partitions": "200",
        "spark.sql.autoBroadcastJoinThreshold": "-1",
        "spark.sql.adaptive.autoBroadcastJoinThreshold": "-1",
        "spark.sql.adaptive.coalescePartitions.enabled": "true",
        "spark.sql.adaptive.skewJoin.enabled": "true",
        "spark.sql.adaptive.skewJoin.skewedPartitionFactor": "5.0",
        "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes": "256MB",
        "spark.sql.adaptive.advisoryPartitionSizeInBytes": "64MB",
        "spark.sql.files.maxPartitionBytes": "128MB",
    },
    "runtime-broadcast": {
        "spark.sql.adaptive.enabled": "true",
        "spark.sql.shuffle.partitions": "200",
        "spark.sql.autoBroadcastJoinThreshold": "-1",
        "spark.sql.adaptive.autoBroadcastJoinThreshold": "10485760",
        "spark.sql.adaptive.coalescePartitions.enabled": "true",
        "spark.sql.adaptive.skewJoin.enabled": "true",
        "spark.sql.adaptive.skewJoin.skewedPartitionFactor": "5.0",
        "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes": "256MB",
        "spark.sql.adaptive.advisoryPartitionSizeInBytes": "64MB",
        "spark.sql.files.maxPartitionBytes": "128MB",
    },
    "skew-split": {
        "spark.sql.adaptive.enabled": "true",
        "spark.sql.shuffle.partitions": "4",
        "spark.sql.autoBroadcastJoinThreshold": "-1",
        "spark.sql.adaptive.autoBroadcastJoinThreshold": "-1",
        "spark.sql.adaptive.coalescePartitions.enabled": "false",
        "spark.sql.adaptive.skewJoin.enabled": "true",
        "spark.sql.adaptive.skewJoin.skewedPartitionFactor": "2.0",
        "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes": "1024",
        "spark.sql.adaptive.advisoryPartitionSizeInBytes": "1024",
        "spark.sql.files.maxPartitionBytes": "32768",
    },
}
_JOINS = ("SortMergeJoin", "BroadcastHashJoin", "ShuffledHashJoin", "BroadcastNestedLoopJoin")
_OPERATOR = re.compile(r"^\((\d+)\) (.*?)\s*(\[codegen id : \d+\])?\s*$")


def report(appointments, patients):
    """The inner equi-join on patient_id, without any hint, then consent_report."""
    return consent_report(appointments.join(patients, "patient_id"))


def apply_settings(spark, settings):
    """Remember spark.conf.get(name, None) for each name, then set it. Returns the remembered dictionary."""
    previous = {}
    for name, value in settings.items():
        previous[name] = spark.conf.get(name, None)
        spark.conf.set(name, value)
    return previous


def restore_settings(spark, previous):
    """Set each remembered value back; unset a name whose remembered value is None."""
    for name, value in previous.items():
        if value is None:
            spark.conf.unset(name)
        else:
            spark.conf.set(name, value)


def initial_facts(plan_text):
    """adaptive, final and joins of one captured formatted plan."""
    lines = plan_text.splitlines()
    # The first plan line: explain(mode="formatted") prints the heading "== Physical Plan ==" above the plan's
    # root; a heading line is not part of the plan (MISMATCHES W2-M entry for Ch27 initial_facts).
    first = next((ln.strip() for ln in lines if ln.strip() and not ln.strip().startswith("==")), "")
    m = re.search(r"isFinalPlan=(true|false)", plan_text)
    joins = []
    for ln in lines:
        op = _OPERATOR.match(ln)
        if op:
            name = op.group(2).strip()
            base = name.split("(")[0].strip()
            if base in _JOINS:
                joins.append(base)
    return {"adaptive": first.startswith("AdaptiveSparkPlan"), "final": m.group(1) if m else None, "joins": joins}


def final_nodes(execution):
    """The nodeName of each node of /sql/<id>?details=true, in order."""
    nodes = execution.get("nodes") if isinstance(execution, dict) else None
    if not isinstance(nodes, list):
        raise ValueError("execution has no nodes")
    out = []
    for n in nodes:
        if not isinstance(n, dict) or "nodeName" not in n:
            raise ValueError("node without nodeName: %r" % (n,))
        out.append(n["nodeName"])
    return out


def is_final(execution):
    """True: AdaptiveSparkPlan with isFinalPlan=true; False: without it; None: no AdaptiveSparkPlan (AQE off)."""
    text = execution.get("planDescription") if isinstance(execution, dict) else None
    if not isinstance(text, str):
        raise ValueError("execution has no planDescription")
    if "AdaptiveSparkPlan" not in text:
        return None
    return "isFinalPlan=true" in text


def aqe_reads(execution):
    """For each AQEShuffleRead node, in plan order: {metric name: metric_int(value)}.

    A metric whose value is not a plain count (on PySpark 4.1.1 'partition data size' is a size text) is kept as
    its text; it is recorded only (U5), never judged.
    """
    out = []
    for n in sorted(execution.get("nodes") or [], key=lambda n: n.get("nodeId", 0)):
        if n.get("nodeName") != "AQEShuffleRead":
            continue
        metrics = {}
        for m in n.get("metrics", []):
            try:
                metrics[m.get("name")] = metric_int(m.get("value"))
            except ValueError:
                metrics[m.get("name")] = str(m.get("value")).replace("\n", " ")
        out.append(metrics)
    return out


def _int(obj, key):
    if key not in obj:
        raise ValueError("missing %s" % key)
    value = obj[key]
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError("%s not an integer: %r" % (key, value))
    return value


def scan_stage(attempts, input_records):
    """The one attempt with inputRecords == input_records and shuffleWriteRecords > 0; None if none; ValueError if more."""
    hits = [a for a in attempts if _int(a, "inputRecords") == input_records and _int(a, "shuffleWriteRecords") > 0]
    if len(hits) > 1:
        raise ValueError("%d scan stages with inputRecords %d" % (len(hits), input_records))
    return hits[0] if hits else None
