@echo off
cd /d "C:\Users\%username%\Desktop\Cloud_4"
echo starting acceptor 2...
start "Acceptor 2" cmd /k "python acceptor_node.py acceptor_2 8504 --manual"
pause