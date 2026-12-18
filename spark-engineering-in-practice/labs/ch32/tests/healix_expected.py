"""Constants shared by the test files (Section 32.5.9); Chapter 31's profiles and manifests."""
CONF = "labs/ch31/healix-pipeline/conf"
SIX = tuple("data/healix/ch29/events-%02d.json" % n for n in range(1, 7))
EIGHT = SIX + ("data/healix/ch30/events-07.json", "data/healix/ch30/events-08.json")
B_SHA = "691abd8d78b8c3ee14020f3ff8612c6c5cd64a56cf342a668522322034a6ea6a"
C_SHA = "2091b6e8a50e83fb5d043730d83f7a8fb5ac1daa92a8d4299c81ef9a3a31ff8c"
