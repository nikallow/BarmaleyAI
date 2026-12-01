import argparse


def main() -> None:
    parser = argparse.ArgumentParser(prog="assistant", description="BarmaleyAI")
    parser.parse_args()
    parser.print_help()


if __name__ == "__main__":
    main()
