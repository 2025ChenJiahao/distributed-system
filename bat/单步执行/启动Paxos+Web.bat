@echo off
cd /d "C:\Users\%username%\Desktop\Cloud_4"

start "Paxos Server" cmd /k "python physical_paxos_server.py"
start "Web App" cmd /k "streamlit run app.py"

echo Paxos + Web 
pause