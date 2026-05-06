@echo off
cd /d "C:\Users\%username%\Desktop\Cloud_4"
echo starting acceptor 1...
start "Acceptor 1" cmd /k "python acceptor_node.py acceptor_1 8503 --manual"
pause