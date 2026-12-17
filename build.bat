@echo off
cd /d "%~dp0"
where cargo >nul 2>nul || (echo Nie znaleziono cargo. Zainstaluj Rusta z https://rustup.rs i otworz ten plik ponownie. & pause & exit /b 1)
echo Buduje mini-torrent (pierwszy raz potrwa kilka minut)...
cargo build --release || (echo. & echo Build nie powiodl sie - zobacz bledy powyzej. & pause & exit /b 1)
echo.
echo Gotowe! Program: %~dp0target\release\mini-torrent.exe
explorer "%~dp0target\release"
pause
