"""Chapter 24 application: one question in three forms, and how many records each moves.

b1-hx-ch24-ex02 starter application: the ex01 listing changed only to import the starter
module labs/ch24/ex02/shuffles.py. Run from the
workspace root:
    python labs/ch24/ex02/healix_shuffles.py [--empty | --mutation] [--pause]
Writes no files (AMB-HX-137): its output is what it prints.
Exit 0 OK (mutation: the planted tie found), 1 FAIL, 2 bad arguments, 3 INCONCLUSIVE.
"""
import contextlib
import importlib
import io
import json
import os
import sys
import time
import urllib.request
from collections import Counter
from datetime import timezone

# S1 Constants -------------------------------------------------------------------------------
SHUFFLES_MODULE = "shuffles"
SHUFFLES_DIR = os.path.join("labs", "ch24", "ex02")
EXTRACT = os.path.join("data", "healix", "ch23", "appointments-2026-03.csv")
TIE = os.path.join("data", "healix", "ch24", "appointments-2026-03-tie.csv")
EMPTY = os.path.join("data", "healix", "ch20", "delta-empty.csv")
FILES = {"normal": EXTRACT, "empty": EMPTY, "mutation": TIE}
PLANTED_TIE = ("P23-0008", "2026-03-18T02:20:00Z", 2)
INSTANT = "yyyy-MM-dd'T'HH:mm:ss'Z'"
# The report, all 400 rows (Section 24.3; the derivation document's table 4.1):
# patient_id, appointments, last_appointment_id, last_start_utc, last_status, last_facility_code
EXPECTED_TEXT = """
P23-0001,3,A23-1200,2026-03-26T02:00:00Z,attended,HX-PAR
P23-0002,3,A23-1143,2026-03-25T21:40:00Z,attended,HX-BLK
P23-0003,3,A23-1086,2026-03-24T22:40:00Z,attended,HX-BLK
P23-0004,3,A23-1029,2026-03-23T23:40:00Z,did_not_attend,HX-BLK
P23-0005,3,A23-0972,2026-03-23T00:40:00Z,attended,HX-BLK
P23-0006,3,A23-0915,2026-03-20T00:20:00Z,attended,HX-CBD
P23-0007,4,A23-1258,2026-03-27T01:20:00Z,attended,HX-PAR
P23-0008,4,A23-1201,2026-03-26T21:00:00Z,attended,HX-BLK
P23-0009,3,A23-1144,2026-03-25T22:00:00Z,cancelled,HX-BLK
P23-0010,3,A23-1087,2026-03-24T23:00:00Z,attended,HX-BLK
P23-0011,3,A23-1030,2026-03-24T00:00:00Z,attended,HX-BLK
P23-0012,3,A23-0973,2026-03-23T01:00:00Z,did_not_attend,HX-BLK
P23-0013,3,A23-0916,2026-03-20T00:40:00Z,attended,HX-CBD
P23-0014,4,A23-1259,2026-03-27T01:40:00Z,attended,HX-PAR
P23-0015,4,A23-1202,2026-03-26T21:20:00Z,attended,HX-BLK
P23-0016,3,A23-1145,2026-03-25T22:20:00Z,attended,HX-BLK
P23-0017,3,A23-1088,2026-03-24T23:20:00Z,attended,HX-BLK
P23-0018,3,A23-1031,2026-03-24T00:20:00Z,attended,HX-BLK
P23-0019,3,A23-0974,2026-03-23T01:20:00Z,attended,HX-BLK
P23-0020,3,A23-0917,2026-03-20T01:00:00Z,did_not_attend,HX-CBD
P23-0021,4,A23-1260,2026-03-27T02:00:00Z,did_not_attend,HX-PAR
P23-0022,4,A23-1203,2026-03-26T21:40:00Z,attended,HX-BLK
P23-0023,3,A23-1146,2026-03-25T22:40:00Z,attended,HX-BLK
P23-0024,3,A23-1089,2026-03-24T23:40:00Z,cancelled,HX-BLK
P23-0025,3,A23-1032,2026-03-24T00:40:00Z,attended,HX-BLK
P23-0026,3,A23-0975,2026-03-23T01:40:00Z,rescheduled,HX-BLK
P23-0027,3,A23-0918,2026-03-20T01:20:00Z,attended,HX-CBD
P23-0028,4,A23-1261,2026-03-27T21:00:00Z,rescheduled,HX-BLK
P23-0029,4,A23-1204,2026-03-26T22:00:00Z,did_not_attend,HX-BLK
P23-0030,3,A23-1147,2026-03-25T23:00:00Z,attended,HX-BLK
P23-0031,3,A23-1090,2026-03-25T00:00:00Z,attended,HX-BLK
P23-0032,3,A23-1033,2026-03-24T01:00:00Z,attended,HX-BLK
P23-0033,3,A23-0976,2026-03-23T02:00:00Z,attended,HX-BLK
P23-0034,3,A23-0919,2026-03-20T01:40:00Z,attended,HX-CBD
P23-0035,4,A23-1262,2026-03-27T21:20:00Z,attended,HX-BLK
P23-0036,4,A23-1205,2026-03-26T22:20:00Z,attended,HX-BLK
P23-0037,3,A23-1148,2026-03-25T23:20:00Z,did_not_attend,HX-BLK
P23-0038,3,A23-1091,2026-03-25T00:20:00Z,attended,HX-BLK
P23-0039,3,A23-1034,2026-03-24T01:20:00Z,cancelled,HX-BLK
P23-0040,3,A23-0977,2026-03-23T02:20:00Z,attended,HX-BLK
P23-0041,3,A23-0920,2026-03-20T02:00:00Z,attended,HX-CBD
P23-0042,4,A23-1263,2026-03-27T21:40:00Z,attended,HX-BLK
P23-0043,4,A23-1206,2026-03-26T22:40:00Z,attended,HX-BLK
P23-0044,3,A23-1149,2026-03-25T23:40:00Z,attended,HX-BLK
P23-0045,3,A23-1092,2026-03-25T00:40:00Z,did_not_attend,HX-BLK
P23-0046,3,A23-1035,2026-03-24T01:40:00Z,attended,HX-BLK
P23-0047,3,A23-0978,2026-03-23T02:40:00Z,attended,HX-BLK
P23-0048,3,A23-0921,2026-03-20T02:20:00Z,attended,HX-CBD
P23-0049,4,A23-1264,2026-03-27T22:00:00Z,attended,HX-BLK
P23-0050,4,A23-1207,2026-03-26T23:00:00Z,attended,HX-BLK
P23-0051,3,A23-1150,2026-03-26T00:00:00Z,attended,HX-BLK
P23-0052,3,A23-1093,2026-03-25T01:00:00Z,attended,HX-BLK
P23-0053,3,A23-1036,2026-03-24T02:00:00Z,did_not_attend,HX-BLK
P23-0054,3,A23-0979,2026-03-23T03:00:00Z,cancelled,HX-BLK
P23-0055,3,A23-0922,2026-03-20T02:40:00Z,attended,HX-CBD
P23-0056,4,A23-1265,2026-03-27T22:20:00Z,cancelled,HX-BLK
P23-0057,4,A23-1208,2026-03-26T23:20:00Z,attended,HX-BLK
P23-0058,3,A23-1151,2026-03-26T00:20:00Z,attended,HX-BLK
P23-0059,3,A23-1094,2026-03-25T01:20:00Z,attended,HX-BLK
P23-0060,3,A23-1037,2026-03-24T02:20:00Z,attended,HX-BLK
P23-0061,3,A23-0980,2026-03-23T03:20:00Z,did_not_attend,HX-BLK
P23-0062,3,A23-0923,2026-03-20T03:00:00Z,rescheduled,HX-CBD
P23-0063,4,A23-1266,2026-03-27T22:40:00Z,attended,HX-BLK
P23-0064,4,A23-1209,2026-03-26T23:40:00Z,rescheduled,HX-BLK
P23-0065,3,A23-1152,2026-03-26T00:40:00Z,attended,HX-BLK
P23-0066,3,A23-1095,2026-03-25T01:40:00Z,attended,HX-BLK
P23-0067,3,A23-1038,2026-03-24T02:40:00Z,attended,HX-BLK
P23-0068,3,A23-0981,2026-03-23T03:40:00Z,attended,HX-BLK
P23-0069,3,A23-0924,2026-03-20T03:20:00Z,cancelled,HX-CBD
P23-0070,4,A23-1267,2026-03-27T23:00:00Z,did_not_attend,HX-BLK
P23-0071,4,A23-1210,2026-03-27T00:00:00Z,cancelled,HX-BLK
P23-0072,3,A23-1153,2026-03-26T01:00:00Z,attended,HX-BLK
P23-0073,3,A23-1096,2026-03-25T02:00:00Z,attended,HX-BLK
P23-0074,3,A23-1039,2026-03-24T03:00:00Z,attended,HX-BLK
P23-0075,3,A23-0982,2026-03-23T04:00:00Z,attended,HX-BLK
P23-0076,3,A23-0925,2026-03-19T21:00:00Z,attended,HX-PAR
P23-0077,4,A23-1268,2026-03-27T23:20:00Z,attended,HX-BLK
P23-0078,4,A23-1211,2026-03-27T00:20:00Z,did_not_attend,HX-BLK
P23-0079,3,A23-1154,2026-03-26T01:20:00Z,attended,HX-BLK
P23-0080,3,A23-1097,2026-03-25T02:20:00Z,attended,HX-BLK
P23-0081,3,A23-1040,2026-03-24T03:20:00Z,rescheduled,HX-BLK
P23-0082,3,A23-0983,2026-03-23T04:20:00Z,attended,HX-BLK
P23-0083,3,A23-0926,2026-03-19T21:20:00Z,attended,HX-PAR
P23-0084,4,A23-1269,2026-03-27T23:40:00Z,attended,HX-BLK
P23-0085,4,A23-1212,2026-03-27T00:40:00Z,attended,HX-BLK
P23-0086,3,A23-1155,2026-03-26T01:40:00Z,cancelled,HX-BLK
P23-0087,3,A23-1098,2026-03-25T02:40:00Z,attended,HX-BLK
P23-0088,3,A23-1041,2026-03-24T03:40:00Z,attended,HX-BLK
P23-0089,3,A23-0984,2026-03-23T04:40:00Z,attended,HX-BLK
P23-0090,3,A23-0927,2026-03-19T21:40:00Z,attended,HX-PAR
P23-0091,4,A23-1270,2026-03-28T00:00:00Z,attended,HX-BLK
P23-0092,4,A23-1213,2026-03-27T01:00:00Z,attended,HX-BLK
P23-0093,3,A23-1156,2026-03-26T02:00:00Z,attended,HX-BLK
P23-0094,3,A23-1099,2026-03-25T03:00:00Z,did_not_attend,HX-BLK
P23-0095,3,A23-1042,2026-03-24T04:00:00Z,attended,HX-BLK
P23-0096,3,A23-0985,2026-03-22T21:00:00Z,attended,HX-CBD
P23-0097,3,A23-0928,2026-03-19T22:00:00Z,attended,HX-PAR
P23-0098,4,A23-1271,2026-03-28T00:20:00Z,attended,HX-BLK
P23-0099,4,A23-1214,2026-03-27T01:20:00Z,attended,HX-BLK
P23-0100,3,A23-1157,2026-03-26T02:20:00Z,rescheduled,HX-BLK
P23-0101,3,A23-1100,2026-03-25T03:20:00Z,cancelled,HX-BLK
P23-0102,3,A23-1043,2026-03-24T04:20:00Z,did_not_attend,HX-BLK
P23-0103,3,A23-0986,2026-03-22T21:20:00Z,attended,HX-CBD
P23-0104,3,A23-0929,2026-03-19T22:20:00Z,attended,HX-PAR
P23-0105,4,A23-1272,2026-03-28T00:40:00Z,attended,HX-BLK
P23-0106,4,A23-1215,2026-03-27T01:40:00Z,attended,HX-BLK
P23-0107,3,A23-1158,2026-03-26T02:40:00Z,attended,HX-BLK
P23-0108,3,A23-1101,2026-03-25T03:40:00Z,attended,HX-BLK
P23-0109,3,A23-1044,2026-03-24T04:40:00Z,attended,HX-BLK
P23-0110,3,A23-0987,2026-03-22T21:40:00Z,did_not_attend,HX-CBD
P23-0111,3,A23-0930,2026-03-19T22:40:00Z,attended,HX-PAR
P23-0112,4,A23-1273,2026-03-27T21:00:00Z,attended,HX-PAR
P23-0113,4,A23-1216,2026-03-27T02:00:00Z,attended,HX-BLK
P23-0114,3,A23-1159,2026-03-26T03:00:00Z,attended,HX-BLK
P23-0115,3,A23-1102,2026-03-25T04:00:00Z,attended,HX-BLK
P23-0116,3,A23-1045,2026-03-23T21:00:00Z,cancelled,HX-CBD
P23-0117,3,A23-0988,2026-03-22T22:00:00Z,rescheduled,HX-CBD
P23-0118,3,A23-0931,2026-03-19T23:00:00Z,did_not_attend,HX-PAR
P23-0119,4,A23-1274,2026-03-27T21:20:00Z,did_not_attend,HX-PAR
P23-0120,4,A23-1217,2026-03-27T02:20:00Z,attended,HX-BLK
P23-0121,3,A23-1160,2026-03-26T03:20:00Z,attended,HX-BLK
P23-0122,3,A23-1103,2026-03-25T04:20:00Z,attended,HX-BLK
P23-0123,3,A23-1046,2026-03-23T21:20:00Z,attended,HX-CBD
P23-0124,3,A23-0989,2026-03-22T22:20:00Z,attended,HX-CBD
P23-0125,3,A23-0932,2026-03-19T23:20:00Z,attended,HX-PAR
P23-0126,4,A23-1275,2026-03-27T21:40:00Z,attended,HX-PAR
P23-0127,4,A23-1218,2026-03-27T02:40:00Z,did_not_attend,HX-BLK
P23-0128,3,A23-1161,2026-03-26T03:40:00Z,attended,HX-BLK
P23-0129,3,A23-1104,2026-03-25T04:40:00Z,attended,HX-BLK
P23-0130,3,A23-1047,2026-03-23T21:40:00Z,attended,HX-CBD
P23-0131,3,A23-0990,2026-03-22T22:40:00Z,cancelled,HX-CBD
P23-0132,3,A23-0933,2026-03-19T23:40:00Z,attended,HX-PAR
P23-0133,4,A23-1276,2026-03-27T22:00:00Z,cancelled,HX-PAR
P23-0134,4,A23-1219,2026-03-27T03:00:00Z,attended,HX-BLK
P23-0135,3,A23-1162,2026-03-26T04:00:00Z,did_not_attend,HX-BLK
P23-0136,3,A23-1105,2026-03-24T21:00:00Z,rescheduled,HX-CBD
P23-0137,3,A23-1048,2026-03-23T22:00:00Z,attended,HX-CBD
P23-0138,3,A23-0991,2026-03-22T23:00:00Z,attended,HX-CBD
P23-0139,3,A23-0934,2026-03-20T00:00:00Z,attended,HX-PAR
P23-0140,4,A23-1277,2026-03-27T22:20:00Z,attended,HX-PAR
P23-0141,4,A23-1220,2026-03-27T03:20:00Z,attended,HX-BLK
P23-0142,3,A23-1163,2026-03-26T04:20:00Z,attended,HX-BLK
P23-0143,3,A23-1106,2026-03-24T21:20:00Z,did_not_attend,HX-CBD
P23-0144,3,A23-1049,2026-03-23T22:20:00Z,attended,HX-CBD
P23-0145,3,A23-0992,2026-03-22T23:20:00Z,attended,HX-CBD
P23-0146,3,A23-0935,2026-03-20T00:20:00Z,cancelled,HX-PAR
P23-0147,4,A23-1278,2026-03-27T22:40:00Z,attended,HX-PAR
P23-0148,4,A23-1221,2026-03-27T03:40:00Z,cancelled,HX-BLK
P23-0149,3,A23-1164,2026-03-26T04:40:00Z,attended,HX-BLK
P23-0150,3,A23-1107,2026-03-24T21:40:00Z,attended,HX-CBD
P23-0151,3,A23-1050,2026-03-23T22:40:00Z,did_not_attend,HX-CBD
P23-0152,3,A23-0993,2026-03-22T23:40:00Z,attended,HX-CBD
P23-0153,3,A23-0936,2026-03-20T00:40:00Z,rescheduled,HX-PAR
P23-0154,4,A23-1279,2026-03-27T23:00:00Z,attended,HX-PAR
P23-0155,4,A23-1222,2026-03-27T04:00:00Z,rescheduled,HX-BLK
P23-0156,3,A23-1165,2026-03-25T21:00:00Z,attended,HX-CBD
P23-0157,3,A23-1108,2026-03-24T22:00:00Z,attended,HX-CBD
P23-0158,3,A23-1051,2026-03-23T23:00:00Z,attended,HX-CBD
P23-0159,3,A23-0994,2026-03-23T00:00:00Z,did_not_attend,HX-CBD
P23-0160,3,A23-0937,2026-03-20T01:00:00Z,attended,HX-PAR
P23-0161,4,A23-1280,2026-03-27T23:20:00Z,attended,HX-PAR
P23-0162,4,A23-1223,2026-03-27T04:20:00Z,attended,HX-BLK
P23-0163,3,A23-1166,2026-03-25T21:20:00Z,cancelled,HX-CBD
P23-0164,3,A23-1109,2026-03-24T22:20:00Z,attended,HX-CBD
P23-0165,3,A23-1052,2026-03-23T23:20:00Z,attended,HX-CBD
P23-0166,3,A23-0995,2026-03-23T00:20:00Z,attended,HX-CBD
P23-0167,3,A23-0938,2026-03-20T01:20:00Z,did_not_attend,HX-PAR
P23-0168,3,A23-0881,2026-03-19T21:00:00Z,attended,HX-BLK
P23-0169,4,A23-1224,2026-03-27T04:40:00Z,attended,HX-BLK
P23-0170,3,A23-1167,2026-03-25T21:40:00Z,attended,HX-CBD
P23-0171,3,A23-1110,2026-03-24T22:40:00Z,attended,HX-CBD
P23-0172,3,A23-1053,2026-03-23T23:40:00Z,rescheduled,HX-CBD
P23-0173,3,A23-0996,2026-03-23T00:40:00Z,attended,HX-CBD
P23-0174,3,A23-0939,2026-03-20T01:40:00Z,attended,HX-PAR
P23-0175,3,A23-0882,2026-03-19T21:20:00Z,did_not_attend,HX-BLK
P23-0176,4,A23-1225,2026-03-26T21:00:00Z,did_not_attend,HX-CBD
P23-0177,3,A23-1168,2026-03-25T22:00:00Z,attended,HX-CBD
P23-0178,3,A23-1111,2026-03-24T23:00:00Z,cancelled,HX-CBD
P23-0179,3,A23-1054,2026-03-24T00:00:00Z,attended,HX-CBD
P23-0180,3,A23-0997,2026-03-23T01:00:00Z,attended,HX-CBD
P23-0181,3,A23-0940,2026-03-20T02:00:00Z,attended,HX-PAR
P23-0182,3,A23-0883,2026-03-19T21:40:00Z,attended,HX-BLK
P23-0183,4,A23-1226,2026-03-26T21:20:00Z,attended,HX-CBD
P23-0184,3,A23-1169,2026-03-25T22:20:00Z,did_not_attend,HX-CBD
P23-0185,3,A23-1112,2026-03-24T23:20:00Z,attended,HX-CBD
P23-0186,3,A23-1055,2026-03-24T00:20:00Z,attended,HX-CBD
P23-0187,3,A23-0998,2026-03-23T01:20:00Z,attended,HX-CBD
P23-0188,3,A23-0941,2026-03-20T21:00:00Z,attended,HX-BLK
P23-0189,3,A23-0884,2026-03-19T22:00:00Z,rescheduled,HX-BLK
P23-0190,4,A23-1227,2026-03-26T21:40:00Z,attended,HX-CBD
P23-0191,3,A23-1170,2026-03-25T22:40:00Z,rescheduled,HX-CBD
P23-0192,3,A23-1113,2026-03-24T23:40:00Z,did_not_attend,HX-CBD
P23-0193,3,A23-1056,2026-03-24T00:40:00Z,cancelled,HX-CBD
P23-0194,3,A23-0999,2026-03-23T01:40:00Z,attended,HX-CBD
P23-0195,3,A23-0942,2026-03-20T21:20:00Z,attended,HX-BLK
P23-0196,3,A23-0885,2026-03-19T22:20:00Z,attended,HX-BLK
P23-0197,4,A23-1228,2026-03-26T22:00:00Z,attended,HX-CBD
P23-0198,3,A23-1171,2026-03-25T23:00:00Z,attended,HX-CBD
P23-0199,3,A23-1114,2026-03-25T00:00:00Z,attended,HX-CBD
P23-0200,3,A23-1057,2026-03-24T01:00:00Z,did_not_attend,HX-CBD
P23-0201,3,A23-1000,2026-03-23T02:00:00Z,attended,HX-CBD
P23-0202,3,A23-0943,2026-03-20T21:40:00Z,attended,HX-BLK
P23-0203,3,A23-0886,2026-03-19T22:40:00Z,attended,HX-BLK
P23-0204,4,A23-1229,2026-03-26T22:20:00Z,attended,HX-CBD
P23-0205,3,A23-1172,2026-03-25T23:20:00Z,attended,HX-CBD
P23-0206,3,A23-1115,2026-03-25T00:20:00Z,attended,HX-CBD
P23-0207,3,A23-1058,2026-03-24T01:20:00Z,attended,HX-CBD
P23-0208,3,A23-1001,2026-03-23T02:20:00Z,cancelled,HX-CBD
P23-0209,3,A23-0944,2026-03-20T22:00:00Z,attended,HX-BLK
P23-0210,3,A23-0887,2026-03-19T23:00:00Z,attended,HX-BLK
P23-0211,4,A23-1230,2026-03-26T22:40:00Z,attended,HX-CBD
P23-0212,3,A23-1173,2026-03-25T23:40:00Z,attended,HX-CBD
P23-0213,3,A23-1116,2026-03-25T00:40:00Z,attended,HX-CBD
P23-0214,3,A23-1059,2026-03-24T01:40:00Z,attended,HX-CBD
P23-0215,3,A23-1002,2026-03-23T02:40:00Z,attended,HX-CBD
P23-0216,3,A23-0945,2026-03-20T22:20:00Z,did_not_attend,HX-BLK
P23-0217,3,A23-0888,2026-03-19T23:20:00Z,attended,HX-BLK
P23-0218,4,A23-1231,2026-03-26T23:00:00Z,attended,HX-CBD
P23-0219,3,A23-1174,2026-03-26T00:00:00Z,attended,HX-CBD
P23-0220,3,A23-1117,2026-03-25T01:00:00Z,attended,HX-CBD
P23-0221,3,A23-1060,2026-03-24T02:00:00Z,attended,HX-CBD
P23-0222,3,A23-1003,2026-03-23T03:00:00Z,attended,HX-CBD
P23-0223,3,A23-0946,2026-03-20T22:40:00Z,cancelled,HX-BLK
P23-0224,3,A23-0889,2026-03-19T23:40:00Z,did_not_attend,HX-BLK
P23-0225,4,A23-1232,2026-03-26T23:20:00Z,cancelled,HX-CBD
P23-0226,3,A23-1175,2026-03-26T00:20:00Z,attended,HX-CBD
P23-0227,3,A23-1118,2026-03-25T01:20:00Z,rescheduled,HX-CBD
P23-0228,3,A23-1061,2026-03-24T02:20:00Z,attended,HX-CBD
P23-0229,3,A23-1004,2026-03-23T03:20:00Z,attended,HX-CBD
P23-0230,3,A23-0947,2026-03-20T23:00:00Z,attended,HX-BLK
P23-0231,3,A23-0890,2026-03-20T00:00:00Z,attended,HX-BLK
P23-0232,4,A23-1233,2026-03-26T23:40:00Z,attended,HX-CBD
P23-0233,3,A23-1176,2026-03-26T00:40:00Z,did_not_attend,HX-CBD
P23-0234,3,A23-1119,2026-03-25T01:40:00Z,attended,HX-CBD
P23-0235,3,A23-1062,2026-03-24T02:40:00Z,attended,HX-CBD
P23-0236,3,A23-1005,2026-03-22T21:00:00Z,attended,HX-PAR
P23-0237,3,A23-0948,2026-03-20T23:20:00Z,attended,HX-BLK
P23-0238,3,A23-0891,2026-03-20T00:20:00Z,cancelled,HX-BLK
P23-0239,4,A23-1234,2026-03-27T00:00:00Z,attended,HX-CBD
P23-0240,3,A23-1177,2026-03-26T01:00:00Z,cancelled,HX-CBD
P23-0241,3,A23-1120,2026-03-25T02:00:00Z,did_not_attend,HX-CBD
P23-0242,3,A23-1063,2026-03-24T03:00:00Z,attended,HX-CBD
P23-0243,3,A23-1006,2026-03-22T21:20:00Z,attended,HX-PAR
P23-0244,3,A23-0949,2026-03-20T23:40:00Z,rescheduled,HX-BLK
P23-0245,3,A23-0892,2026-03-20T00:40:00Z,attended,HX-BLK
P23-0246,4,A23-1235,2026-03-27T00:20:00Z,rescheduled,HX-CBD
P23-0247,3,A23-1178,2026-03-26T01:20:00Z,attended,HX-CBD
P23-0248,3,A23-1121,2026-03-25T02:20:00Z,attended,HX-CBD
P23-0249,3,A23-1064,2026-03-24T03:20:00Z,did_not_attend,HX-CBD
P23-0250,3,A23-1007,2026-03-22T21:40:00Z,attended,HX-PAR
P23-0251,3,A23-0950,2026-03-21T00:00:00Z,attended,HX-BLK
P23-0252,3,A23-0893,2026-03-20T01:00:00Z,attended,HX-BLK
P23-0253,4,A23-1236,2026-03-27T00:40:00Z,attended,HX-CBD
P23-0254,3,A23-1179,2026-03-26T01:40:00Z,attended,HX-CBD
P23-0255,3,A23-1122,2026-03-25T02:40:00Z,cancelled,HX-CBD
P23-0256,3,A23-1065,2026-03-23T21:00:00Z,attended,HX-PAR
P23-0257,3,A23-1008,2026-03-22T22:00:00Z,did_not_attend,HX-PAR
P23-0258,3,A23-0951,2026-03-21T00:20:00Z,attended,HX-BLK
P23-0259,3,A23-0894,2026-03-20T01:20:00Z,attended,HX-BLK
P23-0260,4,A23-1237,2026-03-27T01:00:00Z,attended,HX-CBD
P23-0261,3,A23-1180,2026-03-26T02:00:00Z,attended,HX-CBD
P23-0262,3,A23-1123,2026-03-25T03:00:00Z,attended,HX-CBD
P23-0263,3,A23-1066,2026-03-23T21:20:00Z,rescheduled,HX-PAR
P23-0264,3,A23-1009,2026-03-22T22:20:00Z,attended,HX-PAR
P23-0265,3,A23-0952,2026-03-21T00:40:00Z,did_not_attend,HX-BLK
P23-0266,3,A23-0895,2026-03-20T01:40:00Z,attended,HX-BLK
P23-0267,4,A23-1238,2026-03-27T01:20:00Z,attended,HX-CBD
P23-0268,3,A23-1181,2026-03-26T02:20:00Z,attended,HX-CBD
P23-0269,3,A23-1124,2026-03-25T03:20:00Z,attended,HX-CBD
P23-0270,3,A23-1067,2026-03-23T21:40:00Z,cancelled,HX-PAR
P23-0271,3,A23-1010,2026-03-22T22:40:00Z,attended,HX-PAR
P23-0272,3,A23-0953,2026-03-20T21:00:00Z,attended,HX-PAR
P23-0273,3,A23-0896,2026-03-20T02:00:00Z,did_not_attend,HX-BLK
P23-0274,4,A23-1239,2026-03-27T01:40:00Z,did_not_attend,HX-CBD
P23-0275,3,A23-1182,2026-03-26T02:40:00Z,attended,HX-CBD
P23-0276,3,A23-1125,2026-03-24T21:00:00Z,attended,HX-PAR
P23-0277,3,A23-1068,2026-03-23T22:00:00Z,attended,HX-PAR
P23-0278,3,A23-1011,2026-03-22T23:00:00Z,attended,HX-PAR
P23-0279,3,A23-0954,2026-03-20T21:20:00Z,attended,HX-PAR
P23-0280,3,A23-0897,2026-03-20T02:20:00Z,rescheduled,HX-BLK
P23-0281,4,A23-1240,2026-03-27T02:00:00Z,attended,HX-CBD
P23-0282,3,A23-1183,2026-03-26T03:00:00Z,did_not_attend,HX-CBD
P23-0283,3,A23-1126,2026-03-24T21:20:00Z,attended,HX-PAR
P23-0284,3,A23-1069,2026-03-23T22:20:00Z,attended,HX-PAR
P23-0285,3,A23-1012,2026-03-22T23:20:00Z,cancelled,HX-PAR
P23-0286,3,A23-0955,2026-03-20T21:40:00Z,attended,HX-PAR
P23-0287,3,A23-0898,2026-03-20T02:40:00Z,attended,HX-BLK
P23-0288,4,A23-1241,2026-03-27T02:20:00Z,attended,HX-CBD
P23-0289,3,A23-1184,2026-03-26T03:20:00Z,attended,HX-CBD
P23-0290,3,A23-1127,2026-03-24T21:40:00Z,did_not_attend,HX-PAR
P23-0291,3,A23-1070,2026-03-23T22:40:00Z,attended,HX-PAR
P23-0292,3,A23-1013,2026-03-22T23:40:00Z,attended,HX-PAR
P23-0293,3,A23-0956,2026-03-20T22:00:00Z,attended,HX-PAR
P23-0294,3,A23-0899,2026-03-20T03:00:00Z,attended,HX-BLK
P23-0295,4,A23-1242,2026-03-27T02:40:00Z,attended,HX-CBD
P23-0296,3,A23-1185,2026-03-25T21:00:00Z,attended,HX-PAR
P23-0297,3,A23-1128,2026-03-24T22:00:00Z,attended,HX-PAR
P23-0298,3,A23-1071,2026-03-23T23:00:00Z,did_not_attend,HX-PAR
P23-0299,3,A23-1014,2026-03-23T00:00:00Z,rescheduled,HX-PAR
P23-0300,3,A23-0957,2026-03-20T22:20:00Z,cancelled,HX-PAR
P23-0301,3,A23-0900,2026-03-20T03:20:00Z,attended,HX-BLK
P23-0302,4,A23-1243,2026-03-27T03:00:00Z,cancelled,HX-CBD
P23-0303,3,A23-1186,2026-03-25T21:20:00Z,attended,HX-PAR
P23-0304,3,A23-1129,2026-03-24T22:20:00Z,attended,HX-PAR
P23-0305,3,A23-1072,2026-03-23T23:20:00Z,attended,HX-PAR
P23-0306,3,A23-1015,2026-03-23T00:20:00Z,did_not_attend,HX-PAR
P23-0307,3,A23-0958,2026-03-20T22:40:00Z,attended,HX-PAR
P23-0308,3,A23-0901,2026-03-20T03:40:00Z,attended,HX-BLK
P23-0309,4,A23-1244,2026-03-27T03:20:00Z,attended,HX-CBD
P23-0310,3,A23-1187,2026-03-25T21:40:00Z,attended,HX-PAR
P23-0311,3,A23-1130,2026-03-24T22:40:00Z,attended,HX-PAR
P23-0312,3,A23-1073,2026-03-23T23:40:00Z,attended,HX-PAR
P23-0313,3,A23-1016,2026-03-23T00:40:00Z,attended,HX-PAR
P23-0314,3,A23-0959,2026-03-20T23:00:00Z,did_not_attend,HX-PAR
P23-0315,3,A23-0902,2026-03-20T04:00:00Z,cancelled,HX-BLK
P23-0316,4,A23-1245,2026-03-26T21:00:00Z,attended,HX-PAR
P23-0317,3,A23-1188,2026-03-25T22:00:00Z,cancelled,HX-PAR
P23-0318,3,A23-1131,2026-03-24T23:00:00Z,rescheduled,HX-PAR
P23-0319,3,A23-1074,2026-03-24T00:00:00Z,attended,HX-PAR
P23-0320,3,A23-1017,2026-03-23T01:00:00Z,attended,HX-PAR
P23-0321,3,A23-0960,2026-03-20T23:20:00Z,attended,HX-PAR
P23-0322,3,A23-0903,2026-03-20T04:20:00Z,did_not_attend,HX-BLK
P23-0323,4,A23-1246,2026-03-26T21:20:00Z,did_not_attend,HX-PAR
P23-0324,3,A23-1189,2026-03-25T22:20:00Z,attended,HX-PAR
P23-0325,3,A23-1132,2026-03-24T23:20:00Z,attended,HX-PAR
P23-0326,3,A23-1075,2026-03-24T00:20:00Z,attended,HX-PAR
P23-0327,3,A23-1018,2026-03-23T01:20:00Z,attended,HX-PAR
P23-0328,3,A23-0961,2026-03-22T21:00:00Z,attended,HX-BLK
P23-0329,3,A23-0904,2026-03-20T04:40:00Z,attended,HX-BLK
P23-0330,4,A23-1247,2026-03-26T21:40:00Z,attended,HX-PAR
P23-0331,3,A23-1190,2026-03-25T22:40:00Z,did_not_attend,HX-PAR
P23-0332,3,A23-1133,2026-03-24T23:40:00Z,cancelled,HX-PAR
P23-0333,3,A23-1076,2026-03-24T00:40:00Z,attended,HX-PAR
P23-0334,3,A23-1019,2026-03-23T01:40:00Z,attended,HX-PAR
P23-0335,3,A23-0962,2026-03-22T21:20:00Z,rescheduled,HX-BLK
P23-0336,3,A23-0905,2026-03-19T21:00:00Z,attended,HX-CBD
P23-0337,4,A23-1248,2026-03-26T22:00:00Z,rescheduled,HX-PAR
P23-0338,3,A23-1191,2026-03-25T23:00:00Z,attended,HX-PAR
P23-0339,3,A23-1134,2026-03-25T00:00:00Z,did_not_attend,HX-PAR
P23-0340,3,A23-1077,2026-03-24T01:00:00Z,attended,HX-PAR
P23-0341,3,A23-1020,2026-03-23T02:00:00Z,attended,HX-PAR
P23-0342,3,A23-0963,2026-03-22T21:40:00Z,attended,HX-BLK
P23-0343,3,A23-0906,2026-03-19T21:20:00Z,attended,HX-CBD
P23-0344,4,A23-1249,2026-03-26T22:20:00Z,attended,HX-PAR
P23-0345,3,A23-1192,2026-03-25T23:20:00Z,attended,HX-PAR
P23-0346,3,A23-1135,2026-03-25T00:20:00Z,attended,HX-PAR
P23-0347,3,A23-1078,2026-03-24T01:20:00Z,cancelled,HX-PAR
P23-0348,3,A23-1021,2026-03-23T21:00:00Z,attended,HX-BLK
P23-0349,3,A23-0964,2026-03-22T22:00:00Z,attended,HX-BLK
P23-0350,3,A23-0907,2026-03-19T21:40:00Z,attended,HX-CBD
P23-0351,4,A23-1250,2026-03-26T22:40:00Z,attended,HX-PAR
P23-0352,3,A23-1193,2026-03-25T23:40:00Z,attended,HX-PAR
P23-0353,3,A23-1136,2026-03-25T00:40:00Z,attended,HX-PAR
P23-0354,3,A23-1079,2026-03-24T01:40:00Z,rescheduled,HX-PAR
P23-0355,3,A23-1022,2026-03-23T21:20:00Z,did_not_attend,HX-BLK
P23-0356,3,A23-0965,2026-03-22T22:20:00Z,attended,HX-BLK
P23-0357,3,A23-0908,2026-03-19T22:00:00Z,attended,HX-CBD
P23-0358,4,A23-1251,2026-03-26T23:00:00Z,attended,HX-PAR
P23-0359,3,A23-1194,2026-03-26T00:00:00Z,attended,HX-PAR
P23-0360,3,A23-1137,2026-03-25T01:00:00Z,attended,HX-PAR
P23-0361,3,A23-1080,2026-03-24T02:00:00Z,attended,HX-PAR
P23-0362,3,A23-1023,2026-03-23T21:40:00Z,cancelled,HX-BLK
P23-0363,3,A23-0966,2026-03-22T22:40:00Z,did_not_attend,HX-BLK
P23-0364,3,A23-0909,2026-03-19T22:20:00Z,attended,HX-CBD
P23-0365,4,A23-1252,2026-03-26T23:20:00Z,attended,HX-PAR
P23-0366,3,A23-1195,2026-03-26T00:20:00Z,attended,HX-PAR
P23-0367,3,A23-1138,2026-03-25T01:20:00Z,attended,HX-PAR
P23-0368,3,A23-1081,2026-03-24T21:00:00Z,attended,HX-BLK
P23-0369,3,A23-1024,2026-03-23T22:00:00Z,attended,HX-BLK
P23-0370,3,A23-0967,2026-03-22T23:00:00Z,attended,HX-BLK
P23-0371,3,A23-0910,2026-03-19T22:40:00Z,did_not_attend,HX-CBD
P23-0372,4,A23-1253,2026-03-26T23:40:00Z,did_not_attend,HX-PAR
P23-0373,3,A23-1196,2026-03-26T00:40:00Z,rescheduled,HX-PAR
P23-0374,3,A23-1139,2026-03-25T01:40:00Z,attended,HX-PAR
P23-0375,3,A23-1082,2026-03-24T21:20:00Z,attended,HX-BLK
P23-0376,3,A23-1025,2026-03-23T22:20:00Z,attended,HX-BLK
P23-0377,3,A23-0968,2026-03-22T23:20:00Z,cancelled,HX-BLK
P23-0378,3,A23-0911,2026-03-19T23:00:00Z,attended,HX-CBD
P23-0379,4,A23-1254,2026-03-27T00:00:00Z,cancelled,HX-PAR
P23-0380,3,A23-1197,2026-03-26T01:00:00Z,did_not_attend,HX-PAR
P23-0381,3,A23-1140,2026-03-25T02:00:00Z,attended,HX-PAR
P23-0382,3,A23-1083,2026-03-24T21:40:00Z,attended,HX-BLK
P23-0383,3,A23-1026,2026-03-23T22:40:00Z,attended,HX-BLK
P23-0384,3,A23-0969,2026-03-22T23:40:00Z,attended,HX-BLK
P23-0385,3,A23-0912,2026-03-19T23:20:00Z,attended,HX-CBD
P23-0386,4,A23-1255,2026-03-27T00:20:00Z,attended,HX-PAR
P23-0387,3,A23-1198,2026-03-26T01:20:00Z,attended,HX-PAR
P23-0388,3,A23-1141,2026-03-25T21:00:00Z,did_not_attend,HX-BLK
P23-0389,3,A23-1084,2026-03-24T22:00:00Z,attended,HX-BLK
P23-0390,3,A23-1027,2026-03-23T23:00:00Z,rescheduled,HX-BLK
P23-0391,3,A23-0970,2026-03-23T00:00:00Z,attended,HX-BLK
P23-0392,3,A23-0913,2026-03-19T23:40:00Z,cancelled,HX-CBD
P23-0393,4,A23-1256,2026-03-27T00:40:00Z,attended,HX-PAR
P23-0394,3,A23-1199,2026-03-26T01:40:00Z,cancelled,HX-PAR
P23-0395,3,A23-1142,2026-03-25T21:20:00Z,attended,HX-BLK
P23-0396,3,A23-1085,2026-03-24T22:20:00Z,did_not_attend,HX-BLK
P23-0397,3,A23-1028,2026-03-23T23:20:00Z,attended,HX-BLK
P23-0398,3,A23-0971,2026-03-23T00:20:00Z,attended,HX-BLK
P23-0399,3,A23-0914,2026-03-20T00:00:00Z,attended,HX-CBD
P23-0400,4,A23-1257,2026-03-27T01:00:00Z,attended,HX-PAR
"""
EXPECTED_REPORT = {"normal": [(p, int(n), i, s, st, f) for p, n, i, s, st, f in
                              (ln.split(",") for ln in EXPECTED_TEXT.split())],
                   "empty": []}
EXTRACT_S1 = ("struct<appointment_id:string,patient_id:string,facility_code:string,scheduled_start_utc:timestamp,"
              "status:string,source_sequence:bigint,extracted_at_utc:timestamp>")
FORM_S1 = ("struct<patient_id:string,appointments:bigint,last_appointment_id:string,last_start_utc:timestamp,"
           "last_status:string,last_facility_code:string>")
FORMS = (("A3", "window", "P2"), ("A4", "aggregate", "P3"), ("A5", "join", "P4"))
EXPECTED_FOLLOWUPS = {"normal": (88, 36, 52), "empty": (0, 0, 0)}
# Volumes (Section 24.3, the evidence table): jobs, stages, sorted tasks, input, shuffle written (= read)
EXPECTED_VOLUMES = {"normal": {"A3": (1, 2, [1, 4], 1280, 1280), "A4": (1, 2, [1, 4], 1280, 400),
                               "A5": (2, 3, [1, 1, 4], 2560, 400)},
                    "empty": {"A3": (1, 2, [1, 4], 0, 0), "A4": (1, 2, [1, 4], 0, 0),
                              "A5": (2, 3, [1, 1, 4], 0, 0)}}
EXPECTED_V0 = {"pyspark": "4.1.1", "spark.master": "local[2]", "spark.sql.session.timeZone": "UTC",
               "spark.sql.adaptive.enabled": "false", "spark.sql.shuffle.partitions": "4"}
SHUFFLE_PARTITIONS = 4
LABELS = (("I1", "read", "define the read"),
          ("A1", "extract-checks", "A1 extract checks (one aggregate collect)"),
          ("A2", "ties", "A2 latest_ties(extract).collect()"),
          ("P1", "define-forms", "define by_window, by_aggregate, by_join"),
          ("P2", "explain-window", "P2 by_window.explain(mode=formatted)"),
          ("P3", "explain-aggregate", "P3 by_aggregate.explain(mode=formatted)"),
          ("P4", "explain-join", "P4 by_join.explain(mode=formatted)"),
          ("A3", "window", "A3 latest appointment per patient: window"),
          ("A4", "aggregate", "A4 latest appointment per patient: aggregate"),
          ("A5", "join", "A5 latest appointment per patient: join-back"))
CHECK_ORDER = ("G0", "V0", "S1", "R1", "R2", "T1", "Q1", "Q2", "Q3", "Q4", "B1", "B2", "B3", "B4", "U1", "U2", "U3",
               "U4", "C1", "U5", "U6")
SQL_DEADLINE_S, SQL_POLL_S = 30.0, 0.5
USAGE = "usage: healix_shuffles.py [--empty | --mutation] [--pause]"


# S2 Arguments -------------------------------------------------------------------------------
def parse_args(argv):
    """Return (mode, pause) or None for a usage error. Checked before Spark starts."""
    mode, pause = None, False
    for arg in argv:
        if arg in ("--empty", "--mutation"):
            if mode is not None:
                return None
            mode = arg[2:]
        elif arg == "--pause":
            if pause:
                return None
            pause = True
        else:
            return None
    return (mode or "normal", pause)


def count_records(path):
    with open(path, "rb") as fh:
        return max(fh.read().count(b"\n") - 1, 0)


class Checks:
    def __init__(self):
        self.results = {}

    def put(self, cid, status, detail=""):
        self.results[cid] = (status, detail)

    def status(self, cid):
        return self.results.get(cid, ("SKIPPED", "not run"))[0]

    def line(self, cid):
        status, detail = self.results.get(cid, ("SKIPPED", "not run"))
        if status == "SKIPPED":
            return "CHECK %s SKIPPED (%s)" % (cid, detail)
        if status == "PASS":
            return "CHECK %s PASS" % cid + (" (%s)" % detail if detail else "")
        return "CHECK %s %s: %s" % (cid, status, detail)

    def first(self, cid, reasons, ok_text=""):
        self.put(cid, *(("FAIL", reasons[0]) if reasons else ("PASS", ok_text)))


class RestMissing(Exception):
    """A REST object, field or value the check needs is missing or malformed (INCONCLUSIVE, never PASS)."""


def get_json(url):
    with urllib.request.urlopen(url, timeout=5) as resp:
        return json.loads(resp.read().decode("utf-8"))


def hash_arguments(text):
    """The Arguments lines of the blocks named exactly Exchange whose Arguments begin hashpartitioning(."""
    out, name = [], None
    for line in text.splitlines():
        if line.startswith("(") and ") " in line:
            name = line.split(") ", 1)[1].split(" [codegen")[0].strip()
        elif name == "Exchange" and line.startswith("Arguments: hashpartitioning("):
            out.append(line[len("Arguments: "):])
    return out


def utc_text(value):
    """A collected TimestampType value (a naive local datetime in PySpark classic) as yyyy-MM-ddTHH:mm:ssZ."""
    if value is None:
        return None
    return value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def checksum(rows):
    return sum(int(r[2][4:]) for r in rows if r[2])


def action_jobs(execution):
    """The action's jobs: its SQL execution's successJobIds, sorted (never the label's group; Section 24.5.6)."""
    return sorted(execution.get("successJobIds") or [])


def stage_attempts(base, stage_id):
    """The /stages/<id> response: a list of stage-attempt objects."""
    got = get_json("%s/stages/%d" % (base, stage_id))
    if not isinstance(got, list):
        raise RestMissing("/stages/%d is not a list" % stage_id)
    return got


def main(argv):
    parsed = parse_args(argv)
    if parsed is None:
        sys.stderr.write(USAGE + "\n")
        return 2
    mode, pause = parsed
    extract_path = FILES[mode]

    # S2 imports (before Spark starts) ------------------------------------------------------
    for where in (os.path.abspath(os.path.join("labs", "ch20")), os.path.abspath(os.path.join("labs", "ch23")),
                  os.path.abspath(SHUFFLES_DIR)):
        if where not in sys.path:
            sys.path.insert(1, where)
    try:
        from apply import FIELDS, STATE_SCHEMA, check_header, read_extract
    except Exception as exc:
        sys.stderr.write("IMPORT FAILED: apply %s\n" % exc.__class__.__name__)
        return 1
    try:
        from plans import execution_for, plan_facts
    except Exception as exc:
        sys.stderr.write("IMPORT FAILED: plans %s\n" % exc.__class__.__name__)
        return 1
    try:
        sm = importlib.import_module(SHUFFLES_MODULE)
        REPORT_COLUMNS, FOLLOW_UP = sm.REPORT_COLUMNS, sm.FOLLOW_UP
        forms = {"window": sm.latest_by_window, "aggregate": sm.latest_by_aggregate, "join": sm.latest_by_join}
        latest_ties, followups = sm.latest_ties, sm.followups
        stage_totals, job_stages, conserved = sm.stage_totals, sm.job_stages, sm.conserved
    except Exception as exc:
        sys.stderr.write("IMPORT FAILED: %s %s\n" % (SHUFFLES_MODULE, exc.__class__.__name__))
        return 1
    _ = (FIELDS, STATE_SCHEMA, FOLLOW_UP, REPORT_COLUMNS)

    # S3 header and line count, without Spark ------------------------------------------------
    checks = Checks()
    try:
        g0 = check_header(extract_path)
        if g0 is not None:
            print("G0 FAIL: %s" % g0)
            print("VERIFY FAILED: G0")
            return 1
        n_lines = count_records(extract_path)
    except Exception as exc:
        sys.stderr.write("INPUT UNREADABLE: %s: %s\n" % (exc.__class__.__name__, exc))
        return 1
    checks.put("G0", "PASS", "header the agreed 7 columns")
    print("INPUT extract %d lines (counted without Spark); header OK" % n_lines)
    exp_rows = EXPECTED_REPORT.get(mode, [])
    if exp_rows:
        print("EXPECTED %d rows, %d appointments, checksum %d" % (len(exp_rows), sum(r[1] for r in exp_rows),
                                                                 checksum(exp_rows)))
    elif mode == "empty":
        print("EXPECTED 0 rows")

    # S4 session and settings -----------------------------------------------------------------
    import pyspark
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    spark = (SparkSession.builder.master("local[2]").appName("healix-ch24-shuffles")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.adaptive.enabled", "false")
             .config("spark.sql.shuffle.partitions", str(SHUFFLE_PARTITIONS))
             .config("spark.ui.enabled", "true").getOrCreate())
    sc = spark.sparkContext
    try:
        conf = spark.conf.get
        settings = {"pyspark": pyspark.__version__, "spark.version": spark.version, "spark.master": sc.master,
                    "spark.sql.session.timeZone": conf("spark.sql.session.timeZone"),
                    "defaultParallelism": sc.defaultParallelism,
                    "spark.sql.adaptive.enabled": conf("spark.sql.adaptive.enabled"),
                    "spark.sql.shuffle.partitions": conf("spark.sql.shuffle.partitions"),
                    "spark.sql.autoBroadcastJoinThreshold": conf("spark.sql.autoBroadcastJoinThreshold"),
                    "spark.sql.files.maxPartitionBytes": conf("spark.sql.files.maxPartitionBytes"),
                    "uiWebUrl": sc.uiWebUrl, "applicationId": sc.applicationId}
        print("mode: %s" % mode)
        for k, v in settings.items():
            print("  %-38s %s" % (k, v))
        v0 = ["%s=%s expected %s" % (k, settings[k], want) for k, want in EXPECTED_V0.items()
              if str(settings[k]) != want]
        if str(settings["spark.sql.autoBroadcastJoinThreshold"]).strip() in ("-1", "-1b"):
            v0.append("spark.sql.autoBroadcastJoinThreshold=-1 expected not -1")
        checks.first("V0", v0, "PySpark 4.1.1, local[2], UTC, AQE false, %s shuffle partitions, broadcast on"
                     % EXPECTED_V0["spark.sql.shuffle.partitions"])
        if v0:
            print(checks.line("V0"))
            print("VERIFY FAILED: V0")
            return 1
        ui_url, app_id = sc.uiWebUrl, sc.applicationId
        groups = {}

        def run(label, fn):
            slug, desc = next((s, d) for lb, s, d in LABELS if lb == label)
            gid = "ch24-%s-%s" % (label, slug)
            groups[label] = gid
            sc.setJobGroup(gid, desc)
            try:
                return fn()
            finally:
                sc.setLocalProperty("spark.jobGroup.id", None)
                sc.setLocalProperty("spark.job.description", None)

        # S5 I1 ----------------------------------------------------------------------------------
        extract = run("I1", lambda: read_extract(spark, extract_path))

        # S6 A1, A2 ------------------------------------------------------------------------------
        a1 = run("A1", lambda: extract.agg(
            F.count("*").alias("n"), F.countDistinct("appointment_id").alias("d"),
            F.countDistinct("patient_id").alias("p"),
            F.sum(F.col("appointment_id").isNull().cast("int")).alias("null_id"),
            F.sum(F.col("patient_id").isNull().cast("int")).alias("null_patient"),
            F.sum(F.col("scheduled_start_utc").isNull().cast("int")).alias("null_start")).collect()[0])
        print("EXTRACT %d rows, %d distinct ids, %d patients" % (a1["n"], a1["d"], a1["p"]))
        checks.first("R1", ["extract rows=%d lines=%d" % (a1["n"], n_lines)] if a1["n"] != n_lines else [],
                     "rows %d = lines %d" % (a1["n"], n_lines))
        r2 = (["appointment_id distinct=%d expected %d" % (a1["d"], a1["n"])] if a1["d"] != a1["n"] else [])
        for field, key in (("appointment_id", "null_id"), ("patient_id", "null_patient"),
                           ("scheduled_start_utc", "null_start")):
            if a1[key]:
                r2.append("%s nulls=%d expected 0" % (field, a1[key]))
        checks.first("R2", r2, "ids distinct; no null id, patient or start")
        ties = run("A2", lambda: latest_ties(extract).select(
            "patient_id", F.date_format("scheduled_start_utc", INSTANT).alias("instant"), "appointments").collect())
        ties = sorted((r["patient_id"], r["instant"], r["appointments"]) for r in ties)
        print("TIES %d" % len(ties))
        for t in ties:
            print("TIE %s %s %d appointments" % t)
        if mode == "mutation":
            if ties == [PLANTED_TIE]:
                checks.put("T1", "PASS", "planted tie found: %s %d appointments at its latest start"
                           % (PLANTED_TIE[0], PLANTED_TIE[2]))
            else:
                checks.put("T1", "FAIL", ("T1 %s %s %d appointments" % ties[0]) if ties else "planted tie not found")
        else:
            checks.first("T1", ["T1 %s %s %d appointments" % t for t in ties], "no tie at any patient's latest start")
        s1 = [] if extract.schema.simpleString() == EXTRACT_S1 else ["extract %s" % extract.schema.simpleString()]
        stop = [c for c in ("R1", "R2", "T1") if checks.status(c) == "FAIL"]
        if mode == "mutation" or stop:
            checks.first("S1", s1)
            for cid in CHECK_ORDER:
                if cid in checks.results:
                    print(checks.line(cid))
            print("STOPPED BEFORE THE FORMS: %s" % (", ".join(stop) if stop else "T1"))
            if stop:
                print("VERIFY FAILED: %s" % ", ".join(c for c in CHECK_ORDER if checks.status(c) == "FAIL"))
                return 1
            print("MUTATION OK")
            return 0

        # S7 P1-P4 ---------------------------------------------------------------------------------
        dfs = run("P1", lambda: {name: fn(extract) for name, fn in forms.items()})
        for name, df in dfs.items():
            if df.schema.simpleString() != FORM_S1:
                s1.append("%s %s" % (name, df.schema.simpleString()))
        checks.first("S1", s1, "extract and the three forms as S1")

        def explain(df):
            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                df.explain(mode="formatted")
            return buf.getvalue()

        texts, facts = {}, {}
        for label, name, plabel in FORMS:
            texts[name] = run(plabel, lambda name=name: explain(dfs[name]))
            print("== captured plan: %s (%s) ==" % (name, plabel))
            sys.stdout.write(texts[name])
            f = plan_facts(texts[name])
            f["windows"] = sum(1 for n in f["nodes"] if n == "Window")
            f["aggregates"] = sum(1 for n in f["nodes"] if n.endswith("Aggregate"))
            f["hash_args"] = hash_arguments(texts[name])
            facts[name] = f
            print("PLAN %s: windows=%d aggregates=%d joins=[%s] broadcast_exchanges=%d hash_exchanges=%d adaptive=%s"
                  % (name, f["windows"], f["aggregates"], ", ".join(f["joins"]), f["broadcast_exchanges"],
                     f["hash_exchanges"], "yes" if f["adaptive"] else "no"))
            print("PLAN %s aggregate operators (printed, not checked): %s" % (
                name, ", ".join(n for n in f["nodes"] if n.endswith("Aggregate")) or "none"))
        q1 = []
        for _, name, _ in FORMS:
            if not facts[name]["recognised"]:
                q1.append("plan text not recognised %s" % name)
            elif facts[name]["adaptive"]:
                q1.append("AdaptiveSparkPlan present")
        checks.first("Q1", q1, "three formatted plans recognised; no AdaptiveSparkPlan")

        def hash_ok(f):
            a = f["hash_args"]
            return (f["hash_exchanges"] == 1 and len(a) == 1 and a[0].startswith("hashpartitioning(patient_id")
                    and (", %d)" % SHUFFLE_PARTITIONS) in a[0])

        def plan_fails(name, want_windows, want_aggs, want_joins, want_bx):
            f, out = facts[name], []
            if not (want_windows[0] <= f["windows"] <= want_windows[1]):
                out.append("%s windows=%d expected %s" % (name, f["windows"], "-".join(map(str, want_windows))))
            if f["aggregates"] != want_aggs:
                out.append("%s aggregates=%d expected %d" % (name, f["aggregates"], want_aggs))
            if f["joins"] != want_joins:
                out.append("%s joins=%s expected %s" % (name, f["joins"], want_joins))
            if f["broadcast_exchanges"] != want_bx:
                out.append("%s broadcast_exchanges=%d expected %d" % (name, f["broadcast_exchanges"], want_bx))
            if not hash_ok(f):
                out.append("%s hash_exchanges=%d %s expected 1 hashpartitioning(patient_id, ..., %d)" % (
                    name, f["hash_exchanges"], f["hash_args"], SHUFFLE_PARTITIONS))
            return out

        checks.first("Q2", plan_fails("window", (1, 2), 0, [], 0), "window: Window node(s), one hash Exchange")
        checks.first("Q3", plan_fails("aggregate", (0, 0), 2, [], 0), "aggregate: two aggregates, one hash Exchange")
        checks.first("Q4", plan_fails("join", (0, 0), 2, ["BroadcastHashJoin"], 1),
                     "join: BroadcastHashJoin, one BroadcastExchange, two aggregates, one hash Exchange")

        # S8 A3-A5 -------------------------------------------------------------------------------
        rows, raw = {}, {}
        for label, name, _ in FORMS:
            got = run(label, lambda name=name: dfs[name].collect())
            raw[label] = got
            rows[label] = sorted((r["patient_id"], r["appointments"], r["last_appointment_id"],
                                  utc_text(r["last_start_utc"]), r["last_status"], r["last_facility_code"])
                                 for r in got)
            rs = rows[label]
            print("%s %s: %d rows, %d appointments, checksum %d" % (label, name, len(rs), sum(r[1] or 0 for r in rs),
                                                                   checksum(rs)))
            for r in rs[:5]:
                print("    %s" % "  ".join(str(v) for v in r))
        fu = followups(raw["A3"])
        print("FOLLOW-UPS %d (cancelled %d, did_not_attend %d)" % fu)
        exp = Counter(exp_rows)
        a3 = Counter(rows["A3"])
        if a3 != exp:
            miss, extra = sorted((exp - a3).elements()), sorted((a3 - exp).elements())
            checks.put("B1", "FAIL", "A3 rows=%d total=%d expected %d %d; first missing %s; first extra %s" % (
                len(rows["A3"]), sum(r[1] or 0 for r in rows["A3"]), len(exp_rows), sum(r[1] for r in exp_rows),
                miss[0] if miss else "none", extra[0] if extra else "none"))
        else:
            checks.put("B1", "PASS", "A3 %d rows, total %d, as Section 24.3" % (len(rows["A3"]),
                                                                             sum(r[1] for r in rows["A3"])))
        for cid, lb in (("B2", "A4"), ("B3", "A5")):
            other = Counter(rows[lb])
            if other != a3:
                checks.put(cid, "FAIL", "%s vs A3 missing=%d extra=%d" % (lb, sum((a3 - other).values()),
                                                                         sum((other - a3).values())))
            else:
                checks.put(cid, "PASS", "%s = A3 as multisets (%d rows)" % (lb, len(rows[lb])))
        want_fu = EXPECTED_FOLLOWUPS[mode]
        checks.first("B4", ["follow-ups %d expected %d" % (fu[0], want_fu[0])] if fu != want_fu else [],
                     "follow-ups %d (cancelled %d, did_not_attend %d)" % fu)

        # S9 census and volumes ----------------------------------------------------------------------
        tracker = sc.statusTracker()
        job_ids, table = {}, []
        for label, _, _ in LABELS:
            gid = groups.get(label)
            ids = sorted(tracker.getJobIdsForGroup(gid)) if gid else []
            job_ids[label] = ids
            infos = [tracker.getJobInfo(j) for j in ids]
            status = ",".join(sorted({str(i.status) for i in infos if i is not None})) or "-"
            table.append((label, len(ids) if gid else "none", ",".join(map(str, ids)) or "-", status))
        print("EXECUTION TABLE (status tracker; the label's job group, recorded, not judged)")
        widths = [max(len(str(r[i])) for r in table + [("label", "jobs in group", "job_ids", "status")])
                  for i in range(4)]
        for r in [("label", "jobs in group", "job_ids", "status")] + table:
            print("  ".join(str(v).ljust(w) for v, w in zip(r, widths)))

        base = "%s/api/v1/applications/%s" % ((ui_url or "").rstrip("/"), app_id)
        execs, reason = {}, None
        if not ui_url:
            reason = "no UI address"
        elif not all(job_ids[lb] for lb, _, _ in FORMS):
            reason = "no job recorded for %s" % ", ".join(lb for lb, _, _ in FORMS if not job_ids[lb])
        else:
            url = base + "/sql?details=false&offset=0&length=100"
            deadline = time.monotonic() + SQL_DEADLINE_S
            while True:
                try:
                    data = get_json(url)
                    if not isinstance(data, list):
                        raise RestMissing("SQL response is not a list")
                    found = {lb: execution_for(data, set(job_ids[lb])) for lb, _, _ in FORMS}
                    if all(e is not None and e.get("status") == "COMPLETED" for e in found.values()):
                        execs, reason = found, None
                        break
                    reason = "no single COMPLETED execution for %s within %ds" % (
                        ", ".join(lb for lb, e in found.items() if e is None or e.get("status") != "COMPLETED"),
                        SQL_DEADLINE_S)
                except Exception as exc:
                    reason = "SQL endpoint %s: %s" % (exc.__class__.__name__, exc)
                if time.monotonic() >= deadline:
                    break
                time.sleep(SQL_POLL_S)

        vols, per_job, rest_err = {}, {}, None
        if not reason:
            try:
                for lb, _, _ in FORMS:
                    ex = execs[lb]
                    jobs = action_jobs(ex)
                    if not all(isinstance(j, int) and not isinstance(j, bool) for j in jobs):
                        raise RestMissing("%s successJobIds not integers" % lb)
                    attempts, jinfo = [], []
                    for j in jobs:
                        job = get_json("%s/jobs/%d" % (base, j))
                        try:
                            sids = job_stages(job)
                        except ValueError as exc:
                            raise RestMissing("job %d: %s" % (j, exc))
                        job_attempts, by_stage = [], {}
                        for sid in sids:
                            got = stage_attempts(base, sid)
                            by_stage[sid] = got
                            job_attempts.extend(got)
                        jinfo.append((j, job, by_stage))
                        per_job[(lb, j)] = job_attempts
                        attempts.extend(job_attempts)
                    try:
                        vols[lb] = (ex, jobs, jinfo, stage_totals(attempts))
                    except ValueError as exc:
                        raise RestMissing("%s stage totals: %s" % (lb, exc))
            except Exception as exc:
                rest_err = "%s: %s" % (exc.__class__.__name__, exc)

        u1 = []
        if reason:
            checks.put("U1", "INCONCLUSIVE", reason)
        else:
            for lb, _, _ in FORMS:
                ex, want = execs[lb], EXPECTED_VOLUMES[mode][lb][0]
                n = len(action_jobs(ex))
                if n != want:
                    u1.append("%s jobs=%d expected %d" % (lb, n, want))
                elif ex.get("failedJobIds") or ex.get("runningJobIds"):
                    u1.append("%s failedJobIds=%s runningJobIds=%s" % (lb, ex.get("failedJobIds"),
                                                                      ex.get("runningJobIds")))
            checks.first("U1", u1, "; ".join("%s execution %s jobs %s" % (lb, execs[lb]["id"], action_jobs(execs[lb]))
                                             for lb, _, _ in FORMS))
        ok_rest = not reason and not rest_err
        why = reason or rest_err
        if not ok_rest:
            for cid in ("U2", "U3", "U4", "C1"):
                checks.put(cid, "INCONCLUSIVE", "REST: %s" % why)
        else:
            u2, u3, u4, c1 = [], [], [], []
            for lb, _, _ in FORMS:
                ex, jobs, jinfo, tot = vols[lb]
                _, want_stages, want_tasks, want_in, want_sh = EXPECTED_VOLUMES[mode][lb]
                for j, job, by_stage in jinfo:
                    if job.get("status") != "SUCCEEDED" or job.get("numSkippedStages") != 0:
                        u2.append("%s job %d status=%s numSkippedStages=%s" % (lb, j, job.get("status"),
                                                                              job.get("numSkippedStages")))
                    for sid, atts in sorted(by_stage.items()):
                        if len(atts) != 1 or atts[0].get("status") != "COMPLETE":
                            u2.append("%s stage %d attempts=%d status=%s" % (
                                lb, sid, len(atts), ",".join(str(a.get("status")) for a in atts)))
                    if not conserved(per_job[(lb, j)]):
                        t = stage_totals(per_job[(lb, j)])
                        c1.append("job %d wrote %d read %d" % (j, t["shuffleWriteRecords"], t["shuffleReadRecords"]))
                if tot["stages"] != want_stages or tot["tasks"] != want_tasks:
                    u2.append("%s stages=%d tasks=%s expected %d %s" % (lb, tot["stages"], tot["tasks"], want_stages,
                                                                        want_tasks))
                if tot["inputRecords"] != want_in:
                    u3.append("%s input=%d expected %d" % (lb, tot["inputRecords"], want_in))
                for key, short in (("shuffleWriteRecords", "write"), ("shuffleReadRecords", "read")):
                    if tot[key] != want_sh:
                        u4.append("%s shuffle_%s=%d expected %d" % (lb, short, tot[key], want_sh))
            checks.first("U2", u2, "every job SUCCEEDED, no skipped stage, one COMPLETE attempt per stage; "
                                   "stages and tasks as Section 24.3")
            checks.first("U3", u3, "input records as Section 24.3")
            checks.first("U4", u4, "shuffle records written and read as Section 24.3")
            checks.first("C1", c1, "every job reads what it writes to its shuffle")
        if ok_rest:
            for lb, name, _ in FORMS:
                ex, jobs, jinfo, tot = vols[lb]
                cons = all(conserved(per_job[(lb, j)]) for j in jobs)
                print("VOLUME %s %s: jobs=%d stages=%d tasks=%s input=%d shuffle_write=%d shuffle_read=%d conserved=%s"
                      % (lb, name, len(jobs), tot["stages"], tot["tasks"], tot["inputRecords"],
                         tot["shuffleWriteRecords"], tot["shuffleReadRecords"], "yes" if cons else "no"))
                for j, job, by_stage in jinfo:
                    print("  job %d status=%s numSkippedStages=%s stages=%s" % (
                        j, job.get("status"), job.get("numSkippedStages"),
                        "; ".join("%d:%s tasks=%s in=%s w=%s r=%s" % (
                            sid, a.get("status"), a.get("numTasks"), a.get("inputRecords"),
                            a.get("shuffleWriteRecords"), a.get("shuffleReadRecords"))
                            for sid, atts in sorted(by_stage.items()) for a in atts)))
            checks.put("U5", "RECORDED", "bytes, spill and executor run time recorded, not judged")
            w = {lb: vols[lb][3]["shuffleWriteRecords"] for lb, _, _ in FORMS}
            same = checks.status("B2") == "PASS" and checks.status("B3") == "PASS"
            print("COMPARE same answer: %s (%d rows, %d appointments, follow-ups %d) | window: shuffle_records=%d | "
                  "aggregate: shuffle_records=%d | join: shuffle_records=%d, input read %s | bytes, spill and durations "
                  "recorded, not compared" % (
                      "yes" if same else "no", len(rows["A3"]), sum(r[1] or 0 for r in rows["A3"]), fu[0], w["A3"],
                      w["A4"], w["A5"], "twice" if vols["A5"][3]["inputRecords"] == 2 * vols["A3"][3]["inputRecords"]
                      else "%d records" % vols["A5"][3]["inputRecords"]))
            print("RECORDED " + " | ".join(
                "%s: shuffle_bytes write=%d read=%d; spill memory=%d disk=%d; executor run time %d ms" % (
                    lb, vols[lb][3]["shuffleWriteBytes"], vols[lb][3]["shuffleReadBytes"],
                    vols[lb][3]["memoryBytesSpilled"], vols[lb][3]["diskBytesSpilled"], vols[lb][3]["executorRunTime"])
                for lb, _, _ in FORMS))
            if mode == "empty":
                checks.put("U6", "INCONCLUSIVE", "empty mode: nothing shuffled; zero is not evidence of a smaller "
                                                 "shuffle")
            else:
                u6 = []
                if not w["A4"] < w["A3"]:
                    u6.append("A4 shuffle_write=%d not below A3's %d" % (w["A4"], w["A3"]))
                if w["A5"] != w["A4"]:
                    u6.append("A5 shuffle_write=%d expected A4's %d" % (w["A5"], w["A4"]))
                checks.first("U6", u6, "A4 %d < A3 %d; A5 %d = A4" % (w["A4"], w["A3"], w["A5"]))
            for lb, _, _ in FORMS:
                print("EXECUTION JSON %s: %s" % (lb, json.dumps(vols[lb][0], sort_keys=True)))
                for j, job, by_stage in vols[lb][2]:
                    print("JOB JSON %s %d: %s" % (lb, j, json.dumps(job, sort_keys=True)))
                    for sid, atts in sorted(by_stage.items()):
                        print("STAGE JSON %s %d: %s" % (lb, sid, json.dumps(atts, sort_keys=True)))
        else:
            checks.put("U5", "RECORDED", "nothing to record: %s" % why)
            checks.put("U6", "INCONCLUSIVE", "empty mode: nothing shuffled; zero is not evidence of a smaller shuffle"
                       if mode == "empty" else "REST: %s" % why)

        # S10 summary and exit ---------------------------------------------------------------------
        for cid in CHECK_ORDER:
            print(checks.line(cid))
        failed = [c for c in CHECK_ORDER if checks.status(c) == "FAIL"]
        inconclusive = [c for c in CHECK_ORDER if checks.status(c) == "INCONCLUSIVE"]
        passed = lambda ids: all(checks.status(c) == "PASS" for c in ids)  # noqa: E731
        ok = [passed(("R1", "R2", "T1", "B1", "B2", "B3", "B4")), passed(("Q1", "Q2", "Q3", "Q4")),
              passed(("U1", "U2", "U3", "U4", "C1", "U6"))]
        for flag, text in zip(ok, ("BUSINESS OK", "PLAN OK", "VOLUME OK")):
            if flag:
                print(text)
        if failed:
            print("VERIFY FAILED: %s" % ", ".join(failed))
            code = 1
        elif inconclusive:
            print("VERIFY INCONCLUSIVE: %s" % ", ".join(inconclusive))
            code = 3
        elif all(ok):
            print("VERIFY OK")
            code = 0
        else:
            print("VERIFY INCONCLUSIVE: summary incomplete")
            code = 3
        sys.stdout.flush()
        if pause:
            print("UI open at %s - press Enter to finish" % ui_url)
            sys.stdout.flush()
            try:
                input()
            except EOFError:
                pass
        return code
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
