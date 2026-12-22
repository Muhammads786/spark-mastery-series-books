"""Book 2, Chapter 30, platform lab b2-ch30: a task that stays busy for two minutes, so a second start meets a running job (draft v0.11, not run).
"""
import time


def main():
    print("START %.0f" % time.time())
    time.sleep(120)
    print("END %.0f" % time.time())


if __name__ == "__main__":
    main()
