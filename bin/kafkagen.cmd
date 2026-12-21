@echo off
setlocal EnableExtensions

set "VERSION=1.0.0"
set "JAR_NAME=kafkagen-%VERSION%.jar"
set "SCRIPT_DIR=%~dp0"

rem Locate the kafkagen shaded JAR.
set "JAR_PATH="
if defined KAFKAGEN_JAR (
    if exist "%KAFKAGEN_JAR%" (
        set "JAR_PATH=%KAFKAGEN_JAR%"
    ) else (
        echo Error: KAFKAGEN_JAR is set to "%KAFKAGEN_JAR%", but that file does not exist. 1>&2
        exit /b 1
    )
) else if exist "%SCRIPT_DIR%..\target\%JAR_NAME%" (
    set "JAR_PATH=%SCRIPT_DIR%..\target\%JAR_NAME%"
) else if exist "%SCRIPT_DIR%..\lib\%JAR_NAME%" (
    set "JAR_PATH=%SCRIPT_DIR%..\lib\%JAR_NAME%"
) else if exist "%SCRIPT_DIR%%JAR_NAME%" (
    set "JAR_PATH=%SCRIPT_DIR%%JAR_NAME%"
) else (
    echo Error: Could not find %JAR_NAME%. 1>&2
    echo Searched: 1>&2
    echo   - "%SCRIPT_DIR%..\target\%JAR_NAME%" 1>&2
    echo   - "%SCRIPT_DIR%..\lib\%JAR_NAME%" 1>&2
    echo   - "%SCRIPT_DIR%%JAR_NAME%" 1>&2
    echo Build the JAR with 'mvn clean package' from the repository root, 1>&2
    echo or set KAFKAGEN_JAR to the path of %JAR_NAME%. 1>&2
    exit /b 1
)

rem Resolve a working Java 17+ executable.
set "JAVA_BIN="
if defined JAVA_HOME (
    if exist "%JAVA_HOME%\bin\java.exe" (
        set "JAVA_BIN=%JAVA_HOME%\bin\java.exe"
    ) else (
        echo Error: JAVA_HOME is set to "%JAVA_HOME%", but "%JAVA_HOME%\bin\java.exe" was not found. 1>&2
        exit /b 1
    )
) else (
    where java >nul 2>&1
    if not errorlevel 1 (
        set "JAVA_BIN=java"
    ) else (
        echo Error: Could not find a Java runtime ^(Java 17+ is required^). 1>&2
        echo Install OpenJDK 17+ and ensure 'java' is on PATH or JAVA_HOME is set. 1>&2
        exit /b 1
    )
)

set "TMP_DIR=%TEMP%"
if not defined TMP_DIR set "TMP_DIR=%TMP%"
set "JVER_TMP=%TMP_DIR%\kafkagen-jver-%RANDOM%-%RANDOM%.tmp"
"%JAVA_BIN%" -version >"%JVER_TMP%" 2>&1
if errorlevel 1 (
    del /q "%JVER_TMP%" >nul 2>&1
    echo Error: "%JAVA_BIN%" is not a usable Java runtime ^(Java 17+ is required^). 1>&2
    exit /b 1
)

set "JAVA_VER="
for /f "usebackq tokens=1-3" %%a in ("%JVER_TMP%") do (
    if /i "%%~b"=="version" if not defined JAVA_VER set "JAVA_VER=%%~c"
)
del /q "%JVER_TMP%" >nul 2>&1
if defined JAVA_VER (
    set "JAVA_MAJOR="
    for /f "tokens=1,2 delims=.-+" %%a in ("%JAVA_VER%") do (
        if "%%a"=="1" (
            set "JAVA_MAJOR=%%b"
        ) else (
            set "JAVA_MAJOR=%%a"
        )
    )
)
if defined JAVA_MAJOR (
    echo(%JAVA_MAJOR%| findstr /r "^[0-9][0-9]*$" >nul
    if not errorlevel 1 (
        if %JAVA_MAJOR% LSS 17 (
            echo Error: Java 17+ is required, but "%JAVA_BIN%" reported version %JAVA_VER%. 1>&2
            echo Set JAVA_HOME to a Java 17+ installation or update your PATH. 1>&2
            exit /b 1
        )
    )
)

"%JAVA_BIN%" %KAFKAGEN_JAVA_OPTS% -jar "%JAR_PATH%" %*
set "EXIT_CODE=%ERRORLEVEL%"
exit /b %EXIT_CODE%
