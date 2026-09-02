#Requires -Version 5
<#
    GraphHarness one-click launcher (live LLM via local Ollama).

    What it does:
      1. Ensures an Ollama runtime exists on an ASCII-only path (CJK paths
         break Ollama's -File loading / model store), copying it from
         tools/ollama on first run.
      2. Starts "ollama serve" if it is not already listening on :11434.
      3. Ensures the requested model is pulled.
      4. Exports GH_LLM_* and launches the backend in LIVE mode.

    No API key or internet LLM endpoint is required.

    Usage:
      .\start-live.ps1                      # live mode, default model
      .\start-live.ps1 -Model qwen2.5:1.5b  # pick another Ollama model
      .\start-live.ps1 -Port 8090           # backend on a different port
      .\start-live.ps1 -Mock                # skip Ollama, run Mock backend
#>
param(
    [string]$Model = 'qwen2.5:0.5b',
    [int]$Port = 8080,
    [switch]$Mock
)

$ErrorActionPreference = 'Stop'
$backendDir  = $PSScriptRoot
$projectRoot = Split-Path $backendDir -Parent
$python      = Join-Path $projectRoot 'tools\python312\python.exe'
$appPy       = Join-Path $backendDir 'app.py'

function Test-Listening([int]$p) {
    return [bool](Get-NetTCPConnection -LocalPort $p -State Listen -ErrorAction SilentlyContinue)
}

if (-not (Test-Path $python)) { throw "portable python not found: $python" }
if (-not (Test-Path $appPy))  { throw "app.py not found: $appPy" }

# --- Mock mode: no LLM at all -----------------------------------------
if ($Mock) {
    Write-Host '[GraphHarness] starting in MOCK mode (no LLM).' -ForegroundColor Yellow
    Remove-Item Env:GH_LLM_BASE_URL -ErrorAction SilentlyContinue
    Remove-Item Env:GH_LLM_MODEL    -ErrorAction SilentlyContinue
    Remove-Item Env:GH_LLM_API_KEY  -ErrorAction SilentlyContinue
    & $python $appPy $Port
    return
}

# --- 1) ensure ollama runtime on an ASCII path ------------------------
$asciiRuntime = Join-Path $env:LOCALAPPDATA 'Temp\ollama-run'
$ollamaExe    = Join-Path $asciiRuntime 'ollama.exe'
if (-not (Test-Path $ollamaExe)) {
    $srcOllama = Join-Path $projectRoot 'tools\ollama'
    if (-not (Test-Path (Join-Path $srcOllama 'ollama.exe'))) {
        throw "ollama runtime missing. Expected portable Ollama at: $srcOllama"
    }
    Write-Host "[GraphHarness] preparing ollama runtime at $asciiRuntime ..."
    New-Item -ItemType Directory -Force -Path $asciiRuntime | Out-Null
    Copy-Item (Join-Path $srcOllama 'ollama.exe') $asciiRuntime -Force
    if (Test-Path (Join-Path $srcOllama 'lib')) {
        Copy-Item (Join-Path $srcOllama 'lib') $asciiRuntime -Recurse -Force
    }
}

$env:OLLAMA_MODELS = Join-Path $asciiRuntime 'models'
$env:OLLAMA_HOST   = '127.0.0.1:11434'
$env:HOME          = Join-Path $asciiRuntime 'home'
$env:USERPROFILE   = Join-Path $asciiRuntime 'home'
New-Item -ItemType Directory -Force -Path $env:OLLAMA_MODELS, $env:HOME | Out-Null

# --- 2) start ollama serve if needed ----------------------------------
if (Test-Listening 11434) {
    Write-Host '[GraphHarness] ollama already listening on :11434'
} else {
    Write-Host '[GraphHarness] starting ollama serve ...'
    Start-Process -FilePath $ollamaExe -ArgumentList 'serve' -WindowStyle Hidden
    $up = $false
    for ($i = 0; $i -lt 30; $i++) {
        Start-Sleep -Seconds 1
        try { Invoke-RestMethod 'http://127.0.0.1:11434/api/version' -TimeoutSec 3 | Out-Null; $up = $true; break } catch {}
    }
    if (-not $up) { throw 'ollama failed to start on :11434 within 30s' }
    Write-Host '[GraphHarness] ollama is up.'
}

# --- 3) ensure model present ------------------------------------------
$have = $false
try {
    $tags = Invoke-RestMethod 'http://127.0.0.1:11434/api/tags' -TimeoutSec 8
    $have = [bool]($tags.models | Where-Object { $_.name -eq $Model })
} catch {}
if (-not $have) {
    Write-Host "[GraphHarness] pulling model '$Model' (first run may take a few minutes) ..."
    & $ollamaExe pull $Model
    if ($LASTEXITCODE -ne 0) { throw "failed to pull model '$Model'" }
}
Write-Host "[GraphHarness] model ready: $Model"

# --- 4) export GH_LLM_* and launch backend in live mode ---------------
$env:GH_LLM_BASE_URL = 'http://127.0.0.1:11434/v1'
$env:GH_LLM_MODEL    = $Model
$env:GH_LLM_API_KEY  = 'ollama'   # Ollama ignores this; placeholder only
if (-not $env:GH_LLM_TIMEOUT)    { $env:GH_LLM_TIMEOUT = '120' }
if (-not $env:GH_LLM_MAX_ROUNDS) { $env:GH_LLM_MAX_ROUNDS = '4' }

Write-Host ''
Write-Host '[GraphHarness] launching backend in LIVE mode ...' -ForegroundColor Green
Write-Host ("  LLM     : {0} @ {1}" -f $Model, $env:GH_LLM_BASE_URL)
Write-Host ("  Backend : http://127.0.0.1:{0}" -f $Port)
Write-Host '  Stop    : press Ctrl+C (stops the backend; ollama keeps running)'
Write-Host ''
& $python $appPy $Port
