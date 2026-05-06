@echo off
powershell Invoke-WebRequest "https://www.python.org/ftp/python/3.10.11/python-3.10.11-amd64.exe" -OutFile "py310.exe"
py310.exe /quiet /passive InstallAllUsers=0 PrependPath=1 Include_test=0
echo Python 3.10 ！
pause