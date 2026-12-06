<#
.SYNOPSIS
    Builds the FrozenCache server and PerfTest as Native AOT (Release), and the Rust perftest (release), and
    packages them in one zip.

.DESCRIPTION
    Publishes FrozenCache (the server, with its dashboard) and PerfTest exactly as CI does
    (.github/workflows/dotnet-desktop.yml, job publish-aot), builds the Rust perftest (rust/perftest, same command
    line as PerfTest) with cargo in release mode, then zips them with the layout of the GitHub release packages,
    plus the Rust tool:

        FrozenCache-<version>-<runtime>.zip
            FrozenCache/     the server
            PerfTest/        the load-test tool
            perftest-rust/   its Rust counterpart (not in the GitHub release packages)

    Native AOT compiles for the operating system it runs on: run this script on Windows for a win-x64 package, and
    with PowerShell 7 (pwsh) on Linux for a linux-x64 one. Requirements: the .NET 10 SDK, the native toolchain for
    AOT (Windows: Visual Studio "Desktop development with C++"; Linux: clang and zlib1g-dev), Node.js/npm for the
    dashboard unless -SkipDashboard is given, and Rust (cargo) unless -SkipRust is given.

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

.PARAMETER SkipRust
    Leaves the Rust perftest out of the package (no Rust toolchain needed).

.EXAMPLE
    .\build-package.ps1 -Version 1.2.0
#>
[CmdletBinding()]
param(
    [string] $Version,
    [string] $Runtime,
    [string] $OutputDirectory,
    [switch] $SkipDashboard,
    [switch] $SkipRust
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

$repository = $PSScriptRoot
$solutionDirectory = Join-Path $repository 'FrozenCache'

function Get-DefaultRuntime {
    # Windows PowerShell 5.1 runs only on Windows, and depending on the installed .NET Framework it may not have
    # RuntimeInformation.OSArchitecture: the processor architecture comes from the environment instead (the
    # *W6432 variable is the real one when a 32-bit PowerShell runs on a 64-bit Windows)
    if ($PSVersionTable.PSEdition -ne 'Core' -or $IsWindows) {
        $architecture = if ($env:PROCESSOR_ARCHITEW6432) { $env:PROCESSOR_ARCHITEW6432 } else { $env:PROCESSOR_ARCHITECTURE }
        switch ($architecture) {
            'AMD64' { return 'win-x64' }
            'ARM64' { return 'win-arm64' }
            default { throw "Unsupported processor architecture '$architecture': give the runtime with -Runtime" }
        }
    }

    # PowerShell 7 (.NET), on Linux or macOS
    $architecture = [System.Runtime.InteropServices.RuntimeInformation]::OSArchitecture.ToString().ToLowerInvariant()
    $os = if ($IsLinux) { 'linux' } else { 'osx' }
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

# Rust target triple matching a .NET runtime identifier
function Get-RustTarget([string] $runtime) {
    $targets = @{
        'win-x64' = 'x86_64-pc-windows-msvc'; 'win-arm64' = 'aarch64-pc-windows-msvc'
        'linux-x64' = 'x86_64-unknown-linux-gnu'; 'linux-arm64' = 'aarch64-unknown-linux-gnu'
        'osx-x64' = 'x86_64-apple-darwin'; 'osx-arm64' = 'aarch64-apple-darwin'
    }
    if (-not $targets.ContainsKey($runtime)) { throw "No Rust target known for runtime ${runtime}: pass -SkipRust" }
    return $targets[$runtime]
}

function Invoke-RustBuild([string] $destination) {
    Write-Host "Building the Rust perftest ($Runtime)..." -ForegroundColor Cyan

    if (Test-Path $destination) { Remove-Item $destination -Recurse -Force }
    New-Item -ItemType Directory -Force $destination | Out-Null

    $workspace = Join-Path $repository 'rust'
    $arguments = @('build', '--release', '-p', 'perftest', '--manifest-path', (Join-Path $workspace 'Cargo.toml'))
    $binaries = Join-Path $workspace 'target/release'

    # the host's toolchain by default; another architecture needs its target (rustup target add <triple>)
    if ($Runtime -ne (Get-DefaultRuntime)) {
        $target = Get-RustTarget $Runtime
        $arguments += @('--target', $target)
        $binaries = Join-Path $workspace "target/$target/release"
    }

    # cargo reports its progress on stderr, which Windows PowerShell can turn into errors: judged by exit code only
    $previousPreference = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    try {
        & cargo @arguments
    }
    finally {
        $ErrorActionPreference = $previousPreference
    }
    if ($LASTEXITCODE -ne 0) { throw "cargo build failed for the Rust perftest (exit code $LASTEXITCODE)" }

    $executable = if ($Runtime -like 'win-*') { 'perftest.exe' } else { 'perftest' }
    Copy-Item (Join-Path $binaries $executable) $destination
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
if (-not $SkipRust -and -not (Get-Command cargo -ErrorAction SilentlyContinue)) {
    throw 'cargo is not on the PATH: install Rust (https://rustup.rs) to build the Rust perftest, or pass -SkipRust'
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

$rustDestination = Join-Path $staging 'perftest-rust'
if ($SkipRust) {
    if (Test-Path $rustDestination) { Remove-Item $rustDestination -Recurse -Force }
}
else {
    Invoke-RustBuild $rustDestination
}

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
