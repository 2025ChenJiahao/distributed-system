@echo off
cd /d %USERPROFILE%\Desktop\Cloud_4
python -m pip install -r requirements.txt
python -m streamlit run app.py --server.port 8501 --server.headless true
pause

