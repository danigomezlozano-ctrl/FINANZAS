@echo off
REM Instala dependencias (primera vez) y abre el panel en el navegador.
cd /d %~dp0
if not exist .venv (
  py -3 -m venv .venv
  .venv\Scripts\pip install -r requirements.txt
)
.venv\Scripts\python -m streamlit run app\streamlit_app.py
