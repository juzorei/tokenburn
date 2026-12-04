@echo off
setlocal
cd /d "%~dp0"
python -m pip install -q -r requirements.txt
echo.
echo ==================================================
echo  tokenburn  -  multi-key quota drain
echo  keys.txt: one key per line (10 workers each)
echo  mode: INPUT  ~770k tokens/req  ~$1.5/req
echo ==================================================
if not exist keys.txt (
  echo [!] keys.txt not found. Put your keys there, one per line.
  pause
  exit /b 1
)
python burn.py --keys-file keys.txt --mode input --input-chars 1200000 --stagger 6
pause
