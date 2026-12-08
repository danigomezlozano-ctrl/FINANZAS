#!/usr/bin/env bash
# Instala dependencias en un entorno virtual (primera vez) y abre el panel.
cd "$(dirname "$0")"
if [ ! -d .venv ]; then python3 -m venv .venv && .venv/bin/pip install -r requirements.txt; fi
.venv/bin/python -m streamlit run app/streamlit_app.py
