# Minimal quanting software to check that a windows runner starts jobs: prints all variables
# available to the job and writes a slim log file into the output folder.
#
# Usage:
#   hello_world.cmd [any arguments]
#
# The runners start the `software` with cmd.exe, which does not execute a .ps1: set
# `hello_world.cmd` (next to this file) as `software` of a settings entry with software type
# `custom`; the arguments come from `config_params`.

$ErrorActionPreference = "Stop"

$LogFileName = "hello_world.log"

Write-Output "hello world"
Write-Output "args: $args"

Write-Output "--- variables ---"
Get-ChildItem Env: | Sort-Object Name | ForEach-Object { "$($_.Name)=$($_.Value)" }
Write-Output "--- end of variables ---"

@(
    "time: $((Get-Date).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ssZ'))"
    "host: $env:COMPUTERNAME"
    "user: $env:USERNAME"
    "raw file: $env:RAW_FILE_PATH"
) | Set-Content -LiteralPath (Join-Path $env:OUTPUT_PATH $LogFileName)
