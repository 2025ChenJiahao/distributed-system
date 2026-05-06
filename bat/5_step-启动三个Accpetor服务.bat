@echo off
cd /d "%USERPROFILE%\Desktop\Cloud_4"

echo Initializing project...
python project_init.py --mode simple

echo Starting acceptor 1...
start "Acceptor 1" cmd /k "python acceptor_node.py acceptor_1 8503 --manual"

echo Starting acceptor 2...
start "Acceptor 2" cmd /k "python acceptor_node.py acceptor_2 8504 --manual"

echo Starting acceptor 3...
start "Acceptor 3" cmd /k "python acceptor_node.py acceptor_3 8505 --manual"

echo Starting Paxos Server...
start "Paxos Server" cmd /k "python physical_paxos_server.py"

echo Starting Web App...
start "Web App" cmd /k "streamlit run app.py --server.port 8501 --server.headless true"

echo All services started successfully!
pause