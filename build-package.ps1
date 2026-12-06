<#
.SYNOPSIS
    Builds the FrozenCache server and PerfTest as Native AOT (Release) and packages both in one zip.

.DESCRIPTION
    Publishes FrozenCache (the server, with its dashboard) and PerfTest exactly as CI does
    (.github/workflows/dotnet-desktop.yml, job publish-aot), then zips them with the same layout as the GitHub
    release packages:

        FrozenCache-<version>-<runtime>.zip
            FrozenCache/   the server
            PerfTest/      the load-test tool

    Native AOT compiles for the operating system it runs on: run this script on Windows for a win-x64 package, and
    with PowerShell 7 (pwsh) on Linux for a linux-x64 one. Requirements: the .NET 10 SDK, the native toolchain for
    AOT (Windows: Visual Studio "Desktop development with C++"; Linux: clang and zlib1g-dev), and Node.js/npm for the
    dashboard unless -SkipDashboard is given.

    Runs on Windows PowerShell 5.1 and PowerShell 7.

.PARAMETER Version
    Version in the package name. Default: the current commit's short hash, with "-dirty" if there are uncommitted
    changes.

.PARAMETER Runtime
    .NET runtime identifier. Default: the current platform (win-x64, win-arm64, linux-x64, linux-arm64, osx-x64 or
    osx-arm64). It must match the operating system running the script.

.PARAMETER OutputDirectory
    Where the zip is written. Default: artifacts/ in the repository (git-ignored).

.PARAMETER SkipDashboard
    Builds the server without its Angular dashboard (no Node.js needed); /dashboard is then not served.

.EXAMPLE
    .\build-package.ps1 -Version 1.2.0
#>
[CmdletBinding()]
param(
    [string] $Version,
    [string] $Runtime,
    [string] $OutputDirectory,
    [switch] $SkipDashboard
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

$repository = $PSScriptRoot
$solutionDirectory = Join-Path $repository 'FrozenCache'

function Get-DefaultRuntime {
    $architecture = [System.Runtime.InteropServices.RuntimeInformation]::OSArchitecture.ToString().ToLowerInvariant()
    $isWindowsOs = [System.Runtime.InteropServices.RuntimeInformation]::IsOSPlatform([System.Runtime.InteropServices.OSPlatform]::Windows)
    $isLinuxOs = [System.Runtime.InteropServices.RuntimeInformation]::IsOSPlatform([System.Runtime.InteropServices.OSPlatform]::Linux)

    $os = if ($isWindowsOs) { 'win' } elseif ($isLinuxOs) { 'linux' } else { 'osx' }
    return "$os-$architecture"
}

function Get-DefaultVersion {
    $hash = git -C $repository rev-parse --short HEAD
    if ($LASTEXITCODE -ne 0 -or -not $hash) {
        throw 'Not a git repository: give the version with -Version'
    }

    $changes = git -C $repository status --porcelain
    if ($changes) { return "$hash-dirty" }
    return $hash
}

function Invoke-Publish([string] $project, [string] $destination, [string[]] $extraArguments) {
    Write-Host "Publishing $project ($Runtime)..." -ForegroundColor Cyan

    if (Test-Path $destination) { Remove-Item $destination -Recurse -Force }

    $arguments = @('publish', (Join-Path $solutionDirectory $project), '-c', 'Release', '-r', $Runtime,
        '-f', 'net10.0', '--self-contained', '-o', $destination, '-nologo') + $extraArguments

    & dotnet @arguments
    if ($LASTEXITCODE -ne 0) { throw "dotnet publish failed for $project (exit code $LASTEXITCODE)" }
}

if (-not $Runtime) { $Runtime = Get-DefaultRuntime }
if (-not $Version) { $Version = Get-DefaultVersion }
if (-not $OutputDirectory) { $OutputDirectory = Join-Path $repository 'artifacts' }

if (-not (Get-Command dotnet -ErrorAction SilentlyContinue)) {
    throw 'The .NET SDK (dotnet) is not on the PATH'
}
if (-not $SkipDashboard -and -not (Get-Command npm -ErrorAction SilentlyContinue)) {
    throw 'npm is not on the PATH: install Node.js to build the dashboard, or pass -SkipDashboard'
}

# Windows: the AOT linker is found through Visual Studio's vcvars scripts, and those of Visual Studio 18 call
# vswhere.exe by name, which then fails ("'vswhere.exe' is not recognized") unless the Installer folder is on the
# PATH, as it is in a Developer prompt but not in a plain one. Added for this process only.
if ($Runtime -like 'win-*' -and -not (Get-Command vswhere.exe -ErrorAction SilentlyContinue)) {
    $programFilesX86 = [Environment]::GetFolderPath('ProgramFilesX86')
    $installer = Join-Path $programFilesX86 'Microsoft Visual Studio\Installer'
    if (Test-Path (Join-Path $installer 'vswhere.exe')) {
        $env:PATH = "$installer;$env:PATH"
    }
}

$staging = Join-Path $OutputDirectory "publish/$Runtime"
$package = Join-Path $OutputDirectory "FrozenCache-$Version-$Runtime.zip"

Write-Host "Packaging FrozenCache $Version for $Runtime" -ForegroundColor Cyan

$serverArguments = @()
if ($SkipDashboard) { $serverArguments += '-p:SkipDashboard=true' }

Invoke-Publish 'FrozenCache/FrozenCache.csproj' (Join-Path $staging 'FrozenCache') $serverArguments
Invoke-Publish 'PerfTest/PerfTest.csproj' (Join-Path $staging 'PerfTest') @()

# debug symbols are large (.pdb, or .dbg on Linux) and not needed to run: kept in the staging directory only
$symbols = Get-ChildItem $staging -Recurse -File -Include '*.pdb', '*.dbg', '*.dSYM'

# zipped from a copy without the symbols
$content = Join-Path $OutputDirectory "package/$Runtime"
if (Test-Path $content) { Remove-Item $content -Recurse -Force }
New-Item -ItemType Directory -Force $content | Out-Null
Copy-Item (Join-Path $staging '*') $content -Recurse
Get-ChildItem $content -Recurse -Include '*.pdb', '*.dbg', '*.dSYM' | Remove-Item -Recurse -Force

if (Test-Path $package) { Remove-Item $package -Force }

# Entries added one by one, named with '/': on Windows PowerShell 5.1 both Compress-Archive and
# ZipFile.CreateFromDirectory write '\', which unzip on Linux doesn't read as a directory separator. On PowerShell 7
# for Linux, CreateEntryFromFile also keeps the executable bit.
Add-Type -AssemblyName System.IO.Compression
Add-Type -AssemblyName System.IO.Compression.FileSystem

$root = (Resolve-Path $content).Path.TrimEnd('\', '/')
$zip = [System.IO.Compression.ZipFile]::Open($package, [System.IO.Compression.ZipArchiveMode]::Create)
try {
    foreach ($file in Get-ChildItem $root -Recurse -File) {
        $entryName = $file.FullName.Substring($root.Length + 1).Replace('\', '/')
        [System.IO.Compression.ZipFileExtensions]::CreateEntryFromFile($zip, $file.FullName, $entryName,
            [System.IO.Compression.CompressionLevel]::Optimal) | Out-Null
    }
}
finally {
    $zip.Dispose()
}

Remove-Item $content -Recurse -Force
$contentParent = Split-Path $content -Parent
if (-not (Get-ChildItem $contentParent -Force)) { Remove-Item $contentParent -Force }

$sizeInMb = (Get-Item $package).Length / 1MB
Write-Host ("Created {0} ({1:N1} MB)" -f $package, $sizeInMb) -ForegroundColor Green
if ($symbols) {
    Write-Host "Debug symbols left out of the package are in $staging"
}
