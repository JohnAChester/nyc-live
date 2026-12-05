@echo off
rem John Chester | CISC 5950 Big Data Computing | Practical project | 12/4/2026
rem Builds the project with sbt and runs it on this machine (local mode).
rem
rem Phase 1 (Citi Bike):
rem   run.cmd replay   [out dir] [key=value ...]  StationAlerts on the whole recording in data\status, then stop
rem   run.cmd live     [out dir] [key=value ...]  StationAlerts, picking up new snapshots every minute
rem   run.cmd evaluate [out dir] [key=value ...]  EvaluateAlerts on <out dir>, results to <out dir>\results
rem   Default out dir: out\replay (replay, evaluate) or out\live (live).
rem
rem Phase 2 (subway):
rem   run.cmd subway-schedule                            normal gaps between trains from the static GTFS
rem   run.cmd subway-replay   [out dir] [key=value ...]  SubwayDisruptions on data\subway\trips, then stop
rem   run.cmd subway-live     [out dir] [key=value ...]  SubwayDisruptions, picking up new files every 30 s
rem   run.cmd subway-evaluate [out dir] [key=value ...]  EvaluateSubway, results to <out dir>\results
rem   Default out dir: out\subway-replay (replay, evaluate) or out\subway-live (live).
rem   The subway job joins Citi Bike changes from out\replay\events (replay, evaluate) or
rem   out\live\events (live), so run the phase 1 replay (or live job) first.
rem
rem A replay starts fresh (its out dir is deleted first); live keeps its checkpoint, so it
rem resumes where it stopped.
rem Needs Java 21, sbt and Spark 4.3.0 (uses %SPARK_HOME% if set, otherwise spark-submit on PATH).
setlocal
cd /d %~dp0

set MODE=%1
set OK=
for %%M in (replay live evaluate subway-schedule subway-replay subway-live subway-evaluate) do if "%MODE%"=="%%M" set OK=1
if not defined OK (
  echo Usage: run.cmd ^<replay^|live^|evaluate^|subway-schedule^|subway-replay^|subway-live^|subway-evaluate^> [out dir] [key=value ...]
  exit /b 1
)
set OUT=%2
rem cmd splits key=value at "=", so a missing out dir would make a parameter name the out dir
if not "%OUT%"=="" set OUTCHK=%OUT:\=%
if not "%OUT%"=="" if "%OUTCHK:/=%"=="%OUT%" (
  echo The argument after the mode is the out dir, a path such as out\subway-replay: got "%OUT%"
  exit /b 1
)
if "%OUT%"=="" if "%MODE%"=="live" set OUT=out\live
if "%OUT%"=="" if "%MODE%"=="subway-live" set OUT=out\subway-live
if "%OUT%"=="" if "%MODE:~0,7%"=="subway-" set OUT=out\subway-replay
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

rem Use the station_information file from the first recorded day
for %%F in (data\station_information\station_information-*.json) do (
  set INFO=%%F
  goto haveinfo
)
:haveinfo

if "%MODE%"=="evaluate" (
  call %SUBMIT% --class EvaluateAlerts --master local[*] %JAR% %OUT% %OUT%\results %EXTRA%
  exit /b
)

if "%MODE%"=="subway-schedule" (
  if not exist data\subway\static\gtfs\stop_times.txt python -c "import zipfile; zipfile.ZipFile('data/subway/static/gtfs_subway.zip').extractall('data/subway/static/gtfs')"
  call %SUBMIT% --class SubwaySchedule --master local[*] %JAR% data\subway\static\gtfs data\subway\schedule %EXTRA%
  exit /b
)

rem Bike events from the matching phase 1 run: live for out\subway-live, else the replay
set BIKES=out\replay\events
if /i "%OUT%"=="out\subway-live" set BIKES=out\live\events
if "%MODE%"=="subway-evaluate" (
  call %SUBMIT% --class EvaluateSubway --master local[*] %JAR% %OUT% data\subway\alerts data\subway\schedule %OUT%\results bikeEvents=%BIKES% stationInfo=%INFO% %EXTRA%
  exit /b
)

if "%MODE%"=="subway-replay" (
  python recorder\prepare_replay.py data\subway\trips
  if errorlevel 1 exit /b 1
  if exist %OUT% rmdir /s /q %OUT%
  call %SUBMIT% --class SubwayDisruptions --master local[*] %JAR% replay data\subway\trips data\subway\schedule %OUT% bikeEvents=out\replay\events stationInfo=%INFO% %EXTRA%
  exit /b
)

if "%MODE%"=="subway-live" (
  call %SUBMIT% --class SubwayDisruptions --master local[*] %JAR% live data\subway\trips data\subway\schedule %OUT% bikeEvents=out\live\events stationInfo=%INFO% %EXTRA%
  exit /b
)

if "%MODE%"=="replay" (
  rem Snapshot files must be read in time order: fix file times from names, write MANIFEST.txt
  python recorder\prepare_replay.py data\status
  if errorlevel 1 exit /b 1
  if exist %OUT% rmdir /s /q %OUT%
)

call %SUBMIT% --class StationAlerts --master local[*] %JAR% %MODE% data\status %INFO% %OUT% %EXTRA%
