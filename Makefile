.PHONY: env data caps baseline costs analysis decide adaptive ablate report serve all test

PYTHON ?= python
VENV_ACTIVATE ?= source ~/venvs/padapt/bin/activate

test:
	$(PYTHON) -m unittest discover -s tests -v

serve:
	$(PYTHON) -m uvicorn server.app:app --host 0.0.0.0 --port 8000

env:
	bash scripts/00_env.sh

caps:
	$(PYTHON) scripts/00_capabilities.py

data:
	$(PYTHON) scripts/01_make_datasets.py

load-datas:
	$(PYTHON) scripts/load_custom_datas.py

baseline:
	$(PYTHON) scripts/02_baselines_and_costs.py --skip-cost --skip-features

costs:
	$(PYTHON) scripts/02_baselines_and_costs.py --skip-bulk --skip-layout

analysis:
	$(PYTHON) scripts/02b_pyarrow_explore.py
	$(PYTHON) scripts/03_feature_analysis.py

decide:
	$(PYTHON) scripts/04_train_decisions.py

adaptive:
	$(PYTHON) scripts/05_run_e2e.py
	$(PYTHON) scripts/05b_hdfs_roundtrip.py

ablate:
	$(PYTHON) scripts/06_evaluate_and_ablate.py
	$(PYTHON) scripts/06b_block_b2.py
	$(PYTHON) scripts/06c_extra_ablations.py
	$(PYTHON) scripts/07_build_evidence.py

report:
	$(PYTHON) report/build_diagrams.py
	$(PYTHON) report/build_report.py
	$(PYTHON) report/build_explainer.py

all: test data caps baseline costs analysis decide adaptive ablate report
