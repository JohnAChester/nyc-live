@echo off
rem John Chester | CISC 5950 Big Data Computing | Practical project | 12/4/2026
rem Builds the project with sbt and runs it on this machine (local mode).
rem
rem Usage: run.cmd replay   [out dir] [key=value ...]  StationAlerts on the whole recording in data\status, then stop
rem        run.cmd live     [out dir] [key=value ...]  StationAlerts, picking up new snapshots every minute
rem        run.cmd evaluate [out dir] [key=value ...]  EvaluateAlerts on <out dir>, results to <out dir>\results
rem Default out dir: out\replay (replay, evaluate) or out\live (live).
rem A replay starts fresh (its out dir is deleted first); live keeps its checkpoint, so it
rem resumes where it stopped.
rem Needs Java 21, sbt and Spark 4.3.0 (uses %SPARK_HOME% if set, otherwise spark-submit on PATH).
setlocal
cd /d %~dp0

set MODE=%1
if not "%MODE%"=="replay" if not "%MODE%"=="live" if not "%MODE%"=="evaluate" (
  echo Usage: run.cmd ^<replay^|live^|evaluate^> [out dir] [key=value ...]
  exit /b 1
)
set OUT=%2
if "%OUT%"=="" if "%MODE%"=="live" set OUT=out\live
if "%OUT%"=="" set OUT=out\replay
shift
shift
set EXTRA=
:collect
if "%~1"=="" goto collected
set EXTRA=%EXTRA% %1
shift
goto collect
:collected

rem Streaming checkpoints use Hadoop's native file calls on Windows: hadoop.dll and
rem winutils.exe must be in %HADOOP_HOME%\bin, and that folder on PATH.
if defined HADOOP_HOME set PATH=%HADOOP_HOME%\bin;%PATH%

set SUBMIT=spark-submit.cmd
if defined SPARK_HOME set SUBMIT="%SPARK_HOME%\bin\spark-submit.cmd"
set JAR=target\out\jvm\scala-2.13.18\stationalerts\stationalerts_2.13-0.1-SNAPSHOT.jar

call sbt -batch package
if errorlevel 1 (
  echo sbt build failed.
  exit /b 1
)

if "%MODE%"=="evaluate" (
  call %SUBMIT% --class EvaluateAlerts --master local[*] %JAR% %OUT% %OUT%\results %EXTRA%
  exit /b
)

if "%MODE%"=="replay" (
  rem Snapshot files must be read in time order: fix file times from names, write MANIFEST.txt
  python recorder\prepare_replay.py data\status
  if errorlevel 1 exit /b 1
  if exist %OUT% rmdir /s /q %OUT%
)

rem Use the station_information file from the first recorded day
for %%F in (data\station_information\station_information-*.json) do (
  set INFO=%%F
  goto haveinfo
)
:haveinfo

call %SUBMIT% --class StationAlerts --master local[*] %JAR% %MODE% data\status %INFO% %OUT% %EXTRA%
