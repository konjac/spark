# KQL Demo Launcher
# Usage: .\try-kql.ps1 [scala|python]
# Sets up the environment, compiles Spark, and launches a REPL with KQL demo data.
# Defaults to Scala. Pass "python" for PySpark.

param(
    [ValidateSet("scala", "python")]
    [string]$Mode = "scala"
)

$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot

# ---------- Java ----------
$javaHome = "C:\Program Files\Microsoft\jdk-17.0.18.8-hotspot"
if (-not (Test-Path $javaHome)) {
    Write-Host "ERROR: JAVA_HOME not found at $javaHome" -ForegroundColor Red
    Write-Host "Install Microsoft OpenJDK 17 or edit this script to point to your JDK." -ForegroundColor Yellow
    exit 1
}
$env:JAVA_HOME = $javaHome
$env:PATH = "C:\Program Files\Git\usr\bin;C:\Program Files\Git\bin;C:\Program Files\Git\mingw64\bin;$env:JAVA_HOME\bin;C:\Windows\system32;C:\Windows;C:\Program Files\Git\cmd;C:\Users\$env:USERNAME\.local\bin"
$env:SPARK_HOME = $PSScriptRoot

# ---------- SBT helper ----------
$sbtLaunchJar = "$PSScriptRoot\build\sbt-launch-1.12.8.jar"
function Invoke-Sbt {
    param([string[]]$Commands)
    & java -Xss64m -XX:+IgnoreUnrecognizedVMOptions -Xmx4g `
        "-Dsbt.global.base=project/.sbtboot" `
        "-Dsbt.boot.directory=project/.boot" `
        "-Dsbt.ivy.home=project/.ivy" `
        "-Dsbt.log.noformat=true" `
        -jar $sbtLaunchJar @Commands
    if ($LASTEXITCODE -ne 0) {
        Write-Host "SBT command failed!" -ForegroundColor Red
        exit 1
    }
}

# ---------- Scala mode ----------
if ($Mode -eq "scala") {
    Write-Host ""
    Write-Host "=== Compiling Spark + launching KQL REPL ===" -ForegroundColor Cyan
    Write-Host "=== (First run takes a few minutes; subsequent runs are fast) ===" -ForegroundColor Yellow
    Write-Host ""

    Invoke-Sbt @(
        "set every scalaStyleOnCompile := Unit"
        "set every scalaStyleOnTest := Unit"
        'set LocalProject("sql") / Compile / unmanagedSources += (ThisBuild / baseDirectory).value / "try-kql-init.scala"'
        'set LocalProject("sql") / run / connectInput := true'
        "sql/runMain KqlDemo"
    )
}

# ---------- Python mode ----------
if ($Mode -eq "python") {
    # Ensure uv + venv
    if (-not (Get-Command uv -ErrorAction SilentlyContinue)) {
        Write-Host "Installing uv..." -ForegroundColor Cyan
        irm https://astral.sh/uv/install.ps1 | iex
        $env:Path = "C:\Users\$env:USERNAME\.local\bin;$env:Path"
    }

    $venvDir = "$PSScriptRoot\.venv"
    if (-not (Test-Path "$venvDir\Scripts\python.exe")) {
        Write-Host "Creating Python venv with uv..." -ForegroundColor Cyan
        uv venv $venvDir --python 3.12
    }

    $py = "$venvDir\Scripts\python.exe"
    $py4jCheck = & $py -c "import py4j" 2>&1
    if ($LASTEXITCODE -ne 0) {
        Write-Host "Installing PySpark dependencies..." -ForegroundColor Cyan
        uv pip install --python $py py4j numpy pyarrow pandas
    }

    Write-Host ""
    Write-Host "=== Compiling Spark ===" -ForegroundColor Cyan
    Write-Host ""

    # Package and get classpath
    $sbtOutput = & java -Xss64m -XX:+IgnoreUnrecognizedVMOptions -Xmx4g `
        "-Dsbt.global.base=project/.sbtboot" `
        "-Dsbt.boot.directory=project/.boot" `
        "-Dsbt.ivy.home=project/.ivy" `
        "-Dsbt.log.noformat=true" `
        -jar $sbtLaunchJar `
        "set every scalaStyleOnCompile := Unit" `
        "set every scalaStyleOnTest := Unit" `
        "sql/package" `
        "print sql/Runtime/fullClasspath" 2>&1

    if ($LASTEXITCODE -ne 0) {
        Write-Host "SBT failed!" -ForegroundColor Red
        exit 1
    }

    # Extract JAR paths from SBT output
    $cpLines = $sbtOutput | Where-Object { $_ -match "Attributed\(" } |
        ForEach-Object { if ($_ -match "Attributed\(([^)]+)\)") { $Matches[1] } }

    if ($cpLines.Count -eq 0) {
        Write-Host "Failed to extract classpath from SBT." -ForegroundColor Red
        exit 1
    }

    # Create jars/ directory with symlinks so spark-submit can find them
    $jarsDir = "$PSScriptRoot\jars"
    if (-not (Test-Path $jarsDir)) {
        Write-Host "Creating jars/ directory with $($cpLines.Count) entries..." -ForegroundColor Cyan
        New-Item -Path $jarsDir -ItemType Directory -Force | Out-Null
        foreach ($jar in $cpLines) {
            if (Test-Path $jar) {
                $name = Split-Path $jar -Leaf
                # Use junction/symlink for directories, copy for JARs
                if ((Get-Item $jar).PSIsContainer) {
                    # Skip directories (classes dirs) - we'll use JARs only
                } else {
                    if (-not (Test-Path "$jarsDir\$name")) {
                        New-Item -ItemType HardLink -Path "$jarsDir\$name" -Target $jar -ErrorAction SilentlyContinue | Out-Null
                        if ($LASTEXITCODE -ne 0) {
                            Copy-Item $jar "$jarsDir\$name"
                        }
                    }
                }
            }
        }
        Write-Host "jars/ directory created. Delete it with: Remove-Item -Recurse jars/" -ForegroundColor Yellow
    }

    $env:PYTHONPATH = "$PSScriptRoot\python;$env:PYTHONPATH"
    $env:PYSPARK_PYTHON = $py
    $env:PYSPARK_DRIVER_PYTHON = $py

    Write-Host ""
    Write-Host "=== Launching PySpark KQL Demo ===" -ForegroundColor Cyan
    Write-Host ""

    & $py -i "$PSScriptRoot\try-kql-init.py"
}
