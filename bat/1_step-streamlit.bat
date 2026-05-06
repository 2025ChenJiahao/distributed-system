@echo off
cd /d "%USERPROFILE%\Desktop\Cloud_4"

echo Upgrading streamlit and dependencies...
pip install --upgrade pip
pip install --upgrade streamlit
pip install -r requirements.txt --force-reinstall  # Force reinstall to fix matplotlib/streamlit issues

echo Streamlit setup completed!
pause