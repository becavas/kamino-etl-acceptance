"""Entrada de la unidad ETL pendiente de implementación."""

import argparse


def main():
    """Recibe el catálogo físico de ejecución."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--catalog", required=True, help="Catálogo físico de ejecución.")
    parser.parse_args()
    raise NotImplementedError("La transformación está pendiente de implementación.")


if __name__ == "__main__":
    main()
