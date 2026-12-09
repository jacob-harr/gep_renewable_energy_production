'''
NatCap TEEMs Global GEP: Renewable Energy — Pipeline Runner

Runs the pipeline in order:

  01  01_data_cleaner.py                     clean data in ../data/raw
                                            -> ../data/IRENA_prod_by_country.csv
                                            -> ../data/WB_price_data.csv
  02  02_run_renewable_energy_provisions.py  compute GEP (2019 USD) with the
                                            LCOE resource-rent lambda
                                            -> ../output/*_provision_gep.csv
                                            -> ../output/diagnostics/lcoe_*.csv
  03  03_results_vis.py                      LCOE/lambda diagnostics + figures
                                            -> ../output/diagnostics/

Stage 02 also reads ../data/IRENA_LCOE.csv (IRENA LCOE by country,
region or global, in 2019 USD/kWh), which is not produced by stage 01.
GEP is reported in 2019 USD; there is no PPP conversion.

Each stage runs as a subprocess from this script's directory, so the
scripts' relative paths (../data, ../output) resolve correctly. If any
stage exits non-zero, the runner stops and reports which stage failed.

Usage:
    python run_all.py
'''

import os
import sys
import subprocess

# Ordered pipeline stages: (label, script filename)
STAGES = [
    ('01', '01_data_cleaner.py'),
    ('02', '02_run_renewable_energy_provisions.py'),
    ('03', '03_results_vis.py'),
]


def main():
    here = os.path.dirname(os.path.abspath(__file__))

    for label, script in STAGES:
        script_path = os.path.join(here, script)
        if not os.path.exists(script_path):
            print(f"\n[STAGE {label}] ERROR: {script} not found in {here}")
            sys.exit(1)

        print(f"\n{'=' * 72}")
        print(f"STAGE {label}: {script}")
        print('=' * 72)

        # Run with the same Python interpreter, from this directory
        result = subprocess.run([sys.executable, script], cwd=here)

        if result.returncode != 0:
            print(f"\n{'!' * 72}")
            print(f"STAGE {label} FAILED (exit code {result.returncode}). "
                  f"Pipeline stopped.")
            print('!' * 72)
            sys.exit(result.returncode)

    print(f"\n{'=' * 72}")
    print("PIPELINE COMPLETE — all stages finished successfully.")
    print('=' * 72)


if __name__ == '__main__':
    main()