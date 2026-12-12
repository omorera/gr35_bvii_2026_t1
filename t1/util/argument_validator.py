import os
import sys

USAGE = (
    "Uso: spark-submit main.py <ciclista.csv> <ruta.csv> <actividad.csv>"
)

def validate_arguments(args: list):
    """
    Validate the main arguments of the program
    """
    if len(args) != 3:
        print(USAGE)
        sys.exit(1)

    for path in args:
        if not os.path.isfile(path):
            print(f"File does not exists '{path}'")
            sys.exit(1)
        if not path.lower().endswith(".csv"):
            print(f"File: '{path}' is not csv file")
            sys.exit(1)
