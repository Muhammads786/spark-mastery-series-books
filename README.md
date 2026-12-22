[![notebooks](https://github.com/Muhammads786/spark-mastery-series-books/actions/workflows/notebooks.yml/badge.svg)](https://github.com/Muhammads786/spark-mastery-series-books/actions/workflows/notebooks.yml)

# Spark Mastery Series: companion code

Companion notebooks for the Spark Mastery Series by Muhammad Salah-ud-Din, published by Alghani Innotech. Open a chapter in Google Colab with its badge, or clone this repository and open the notebook locally.

The notebooks workflow checks that every notebook is valid JSON and that every link in the series README, the Book 1 README, and the Book 2 README points at a file in the repository. The workflow only reads those files.

## Books

### Book 1: Spark Engineering in Practice

Notebooks, lab programs, and Healix teaching data for Book 1 are in [`spark-engineering-in-practice/`](spark-engineering-in-practice/). This is the current testing version of the companion code. Some results in chapters 8-34 are still being verified.

Chapter 1 is the setup check, [`setup-check.ipynb`](spark-engineering-in-practice/notebooks/setup-check.ipynb). Learner notebooks cover chapters 2 through 34. Run the cells of a notebook in order, from top to bottom. The setup cells install the chapter's packages and write that chapter's lab files.

| Chapter | Title | Notebook | Colab |
|---|---|---|---|
| 1 | Setup check | [setup-check.ipynb](spark-engineering-in-practice/notebooks/setup-check.ipynb) | [![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/Muhammads786/spark-mastery-series-books/blob/main/spark-engineering-in-practice/notebooks/setup-check.ipynb) |
| 2 | First Spark application | [ch02.ipynb](spark-engineering-in-practice/notebooks/ch02.ipynb) | [![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/Muhammads786/spark-mastery-series-books/blob/main/spark-engineering-in-practice/notebooks/ch02.ipynb) |
| 3 | Read and transform | [ch03.ipynb](spark-engineering-in-practice/notebooks/ch03.ipynb) | [![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/Muhammads786/spark-mastery-series-books/blob/main/spark-engineering-in-practice/notebooks/ch03.ipynb) |
| 4 | Change requirements | [ch04.ipynb](spark-engineering-in-practice/notebooks/ch04.ipynb) | [![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/Muhammads786/spark-mastery-series-books/blob/main/spark-engineering-in-practice/notebooks/ch04.ipynb) |
| 5 | Understand the execution | [ch05.ipynb](spark-engineering-in-practice/notebooks/ch05.ipynb) | [![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/Muhammads786/spark-mastery-series-books/blob/main/spark-engineering-in-practice/notebooks/ch05.ipynb) |
| 6 | Build independently | [ch06.ipynb](spark-engineering-in-practice/notebooks/ch06.ipynb) | [![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/Muhammads786/spark-mastery-series-books/blob/main/spark-engineering-in-practice/notebooks/ch06.ipynb) |
| 7 | Lazy evaluation and query plans | [ch07.ipynb](spark-engineering-in-practice/notebooks/ch07.ipynb) | [![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/Muhammads786/spark-mastery-series-books/blob/main/spark-engineering-in-practice/notebooks/ch07.ipynb) |
| 8 | The Spark UI in depth | [ch08.ipynb](spark-engineering-in-practice/notebooks/ch08.ipynb) | [![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/Muhammads786/spark-mastery-series-books/blob/main/spark-engineering-in-practice/notebooks/ch08.ipynb) |
| 9 | Driver, executors and partitions | [ch09.ipynb](spark-engineering-in-practice/notebooks/ch09.ipynb) | [![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/Muhammads786/spark-mastery-series-books/blob/main/spark-engineering-in-practice/notebooks/ch09.ipynb) |
| 10 | Local vs distributed; partition planning | [ch10.ipynb](spark-engineering-in-practice/notebooks/ch10.ipynb) | [![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/Muhammads786/spark-mastery-series-books/blob/main/spark-engineering-in-practice/notebooks/ch10.ipynb) |
| 11 | Schemas and reading data | [ch11.ipynb](spark-engineering-in-practice/notebooks/ch11.ipynb) | [![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/Muhammads786/spark-mastery-series-books/blob/main/spark-engineering-in-practice/notebooks/ch11.ipynb) |
| 12 | Columns and expressions | [ch12.ipynb](spark-engineering-in-practice/notebooks/ch12.ipynb) | [![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/Muhammads786/spark-mastery-series-books/blob/main/spark-engineering-in-practice/notebooks/ch12.ipynb) |
| 13 | Aggregations | [ch13.ipynb](spark-engineering-in-practice/notebooks/ch13.ipynb) | [![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/Muhammads786/spark-mastery-series-books/blob/main/spark-engineering-in-practice/notebooks/ch13.ipynb) |
| 14 | Joins and grain | [ch14.ipynb](spark-engineering-in-practice/notebooks/ch14.ipynb) | [![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/Muhammads786/spark-mastery-series-books/blob/main/spark-engineering-in-practice/notebooks/ch14.ipynb) |
| 15 | Window functions | [ch15.ipynb](spark-engineering-in-practice/notebooks/ch15.ipynb) | [![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/Muhammads786/spark-mastery-series-books/blob/main/spark-engineering-in-practice/notebooks/ch15.ipynb) |
| 16 | Nulls, dates and time zones | [ch16.ipynb](spark-engineering-in-practice/notebooks/ch16.ipynb) | [![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/Muhammads786/spark-mastery-series-books/blob/main/spark-engineering-in-practice/notebooks/ch16.ipynb) |
| 17 | Nested JSON | [ch17.ipynb](spark-engineering-in-practice/notebooks/ch17.ipynb) | [![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/Muhammads786/spark-mastery-series-books/blob/main/spark-engineering-in-practice/notebooks/ch17.ipynb) |
| 18 | DataFrame and SQL parity | [ch18.ipynb](spark-engineering-in-practice/notebooks/ch18.ipynb) | [![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/Muhammads786/spark-mastery-series-books/blob/main/spark-engineering-in-practice/notebooks/ch18.ipynb) |
| 19 | File formats and validation | [ch19.ipynb](spark-engineering-in-practice/notebooks/ch19.ipynb) | [![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/Muhammads786/spark-mastery-series-books/blob/main/spark-engineering-in-practice/notebooks/ch19.ipynb) |
| 20 | Idempotent writes | [ch20.ipynb](spark-engineering-in-practice/notebooks/ch20.ipynb) | [![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/Muhammads786/spark-mastery-series-books/blob/main/spark-engineering-in-practice/notebooks/ch20.ipynb) |
| 21 | Delta: MERGE and time travel | [ch21.ipynb](spark-engineering-in-practice/notebooks/ch21.ipynb) | [![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/Muhammads786/spark-mastery-series-books/blob/main/spark-engineering-in-practice/notebooks/ch21.ipynb) |
| 22 | An end-to-end batch pipeline | [ch22.ipynb](spark-engineering-in-practice/notebooks/ch22.ipynb) | [![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/Muhammads786/spark-mastery-series-books/blob/main/spark-engineering-in-practice/notebooks/ch22.ipynb) |
| 23 | Reading query plans | [ch23.ipynb](spark-engineering-in-practice/notebooks/ch23.ipynb) | [![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/Muhammads786/spark-mastery-series-books/blob/main/spark-engineering-in-practice/notebooks/ch23.ipynb) |
| 24 | Jobs, stages, tasks and shuffles | [ch24.ipynb](spark-engineering-in-practice/notebooks/ch24.ipynb) | [![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/Muhammads786/spark-mastery-series-books/blob/main/spark-engineering-in-practice/notebooks/ch24.ipynb) |
| 25 | Join strategies and skew | [ch25.ipynb](spark-engineering-in-practice/notebooks/ch25.ipynb) | [![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/Muhammads786/spark-mastery-series-books/blob/main/spark-engineering-in-practice/notebooks/ch25.ipynb) |
| 26 | Partitioning, caching and small files | [ch26.ipynb](spark-engineering-in-practice/notebooks/ch26.ipynb) | [![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/Muhammads786/spark-mastery-series-books/blob/main/spark-engineering-in-practice/notebooks/ch26.ipynb) |
| 27 | Adaptive query execution | [ch27.ipynb](spark-engineering-in-practice/notebooks/ch27.ipynb) | [![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/Muhammads786/spark-mastery-series-books/blob/main/spark-engineering-in-practice/notebooks/ch27.ipynb) |
| 28 | Structured Streaming basics | [ch28.ipynb](spark-engineering-in-practice/notebooks/ch28.ipynb) | [![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/Muhammads786/spark-mastery-series-books/blob/main/spark-engineering-in-practice/notebooks/ch28.ipynb) |
| 29 | Event time, watermarks and late data | [ch29.ipynb](spark-engineering-in-practice/notebooks/ch29.ipynb) | [![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/Muhammads786/spark-mastery-series-books/blob/main/spark-engineering-in-practice/notebooks/ch29.ipynb) |
| 30 | Checkpoints and restart | [ch30.ipynb](spark-engineering-in-practice/notebooks/ch30.ipynb) | [![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/Muhammads786/spark-mastery-series-books/blob/main/spark-engineering-in-practice/notebooks/ch30.ipynb) |
| 31 | Project layout, configuration and packaging | [ch31.ipynb](spark-engineering-in-practice/notebooks/ch31.ipynb) | [![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/Muhammads786/spark-mastery-series-books/blob/main/spark-engineering-in-practice/notebooks/ch31.ipynb) |
| 32 | Testing Spark code | [ch32.ipynb](spark-engineering-in-practice/notebooks/ch32.ipynb) | [![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/Muhammads786/spark-mastery-series-books/blob/main/spark-engineering-in-practice/notebooks/ch32.ipynb) |
| 33 | Logging, scheduling and documentation | [ch33.ipynb](spark-engineering-in-practice/notebooks/ch33.ipynb) | [![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/Muhammads786/spark-mastery-series-books/blob/main/spark-engineering-in-practice/notebooks/ch33.ipynb) |
| 34 | The capstone: brief and defense | [ch34.ipynb](spark-engineering-in-practice/notebooks/ch34.ipynb) | [![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/Muhammads786/spark-mastery-series-books/blob/main/spark-engineering-in-practice/notebooks/ch34.ipynb) |

### Book 2: Spark in Industry: Cloud Deployment and Operations

Platform labs, Healix teaching fixtures, and exercise specifications for Book 2 are in [`spark-in-industry/`](spark-in-industry/). This is the current v0.11 staging of 30 cloud platform labs across Databricks, AWS, Azure/Fabric, GCP, and incident drills, plus Healix fixtures and exercise specs. The scripts passed static checks only. They are ready for independent cloud runs. Colab exercise notebooks will be added next.

Each lab folder under [`spark-in-industry/infra/`](spark-in-industry/infra/) has `up.sh`, `lab.sh`, `verify.sh`, and `down.sh`. Run those four scripts in that order. `down.sh` lists the lab resources again and fails when teardown is not proven.

*Later books in the series will be added in their own folders.*

## Running locally

```bash
git clone https://github.com/Muhammads786/spark-mastery-series-books
cd spark-mastery-series-books
```

Open a notebook under `spark-engineering-in-practice/notebooks/`. The setup cells ask for Python 3.13 and Java 21, and they install PySpark 4.1.1. Chapters 21 and 22 also install delta-spark 4.3.1. Chapters 32 and later also install pytest 9.1.1.

The same lab programs are in [`spark-engineering-in-practice/labs/`](spark-engineering-in-practice/labs/). Supporting programs the notebooks write are in [`spark-engineering-in-practice/tools/`](spark-engineering-in-practice/tools/). Healix teaching files are in [`spark-engineering-in-practice/data/`](spark-engineering-in-practice/data/). Those files were extracted from the notebook sources without starting Spark. Chapters 3 to 7 include CSV fixtures. From chapter 8 on, the generator programs that a notebook runs produce most of the teaching rows. Those generators are checked in as source.

## License

- **Code:** MIT License. See [`LICENSE`](LICENSE). Copyright (c) 2026 Muhammad Salah-ud-Din.
- **Book text:** CC BY-NC-ND 4.0. The manuscript stays with the book. Share it unchanged, with credit, for non-commercial use.
- **Data:** The Healix teaching data is fictional and invented for teaching. It is licensed under CC BY 4.0. See [`LICENSE-DATA`](LICENSE-DATA). It has no clinical validation and no role in clinical or production systems.
