@echo off
cd /d "C:\Users\%username%\Desktop\Cloud_4"
echo starting acceptor 3...
start "Acceptor 3" cmd /k "python acceptor_node.py acceptor_3 8505 --manual"
pause