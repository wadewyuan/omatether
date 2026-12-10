# Install omatether on Windows from a GitHub release:
#
#   irm https://raw.githubusercontent.com/wadewyuan/omatether/main/install.ps1 | iex
#
# Installs omatether.exe and photon-sidecar\ under $env:LOCALAPPDATA\omatether\bin
# (override with $env:OMATETHER_INSTALL_DIR) and adds that directory to your user PATH.
# Re-run it to upgrade.
#
#   $env:OMATETHER_VERSION = "0.2.0"   a specific release instead of the latest

$ErrorActionPreference = "Stop"

$Repo = "wadewyuan/omatether"
$Target = "x86_64-pc-windows-msvc"
$BinDir = if ($env:OMATETHER_INSTALL_DIR) { $env:OMATETHER_INSTALL_DIR } else { Join-Path $env:LOCALAPPDATA "omatether\bin" }

if ([System.Runtime.InteropServices.RuntimeInformation]::OSArchitecture -ne "X64") {
    throw "No prebuilt Windows binary for $([System.Runtime.InteropServices.RuntimeInformation]::OSArchitecture); build from source with: cargo install --locked --git https://github.com/$Repo"
}

$Version = $env:OMATETHER_VERSION
if (-not $Version) {
    $Resp = Invoke-WebRequest -Uri "https://github.com/$Repo/releases/latest" -MaximumRedirection 0 -ErrorAction SilentlyContinue -SkipHttpErrorCheck
    $Location = $Resp.Headers["Location"]
    if (-not $Location) {
        $Latest = Invoke-RestMethod -Uri "https://api.github.com/repos/$Repo/releases/latest"
        $Version = $Latest.tag_name
    } else {
        $Version = ($Location -split "/tag/")[-1]
    }
}
$Version = $Version.TrimStart("v")
if ($Version -notmatch "^[0-9]") {
    throw "Could not determine the latest version (got '$Version')"
}

$Name = "omatether-$Version-$Target"
$Base = "https://github.com/$Repo/releases/download/v$Version"
$Tmp = Join-Path ([System.IO.Path]::GetTempPath()) ("omatether-install-" + [System.Guid]::NewGuid().ToString("N"))
New-Item -ItemType Directory -Force -Path $Tmp | Out-Null

try {
    $ZipPath = Join-Path $Tmp "$Name.zip"
    $ShaPath = Join-Path $Tmp "$Name.zip.sha256"

    Write-Host "Downloading omatether $Version for $Target"
    Invoke-WebRequest -Uri "$Base/$Name.zip" -OutFile $ZipPath
    Invoke-WebRequest -Uri "$Base/$Name.zip.sha256" -OutFile $ShaPath

    $Want = ((Get-Content $ShaPath -Raw).Trim() -split "\s+")[0].ToLowerInvariant()
    $Got = (Get-FileHash -Algorithm SHA256 $ZipPath).Hash.ToLowerInvariant()
    if ($Want -ne $Got) {
        throw "Checksum mismatch: expected $Want, got $Got"
    }

    Expand-Archive -Path $ZipPath -DestinationPath $Tmp -Force
    $Stage = Join-Path $Tmp $Name

    # Stop a running task before replacing omatether.exe (Windows locks running binaries).
    $null = & schtasks /End /TN Omatether 2>$null
    Start-Sleep -Milliseconds 500

    New-Item -ItemType Directory -Force -Path $BinDir | Out-Null
    Copy-Item (Join-Path $Stage "omatether.exe") (Join-Path $BinDir "omatether.exe") -Force

    $SidecarDir = Join-Path $BinDir "photon-sidecar"
    if (Test-Path $SidecarDir) {
        Remove-Item $SidecarDir -Recurse -Force
    }
    Copy-Item (Join-Path $Stage "photon-sidecar") $SidecarDir -Recurse -Force

    $UserPath = [Environment]::GetEnvironmentVariable("Path", "User")
    $Entries = @()
    if ($UserPath) {
        $Entries = $UserPath -split ";" | Where-Object { $_ -ne "" }
    }
    if (-not ($Entries | Where-Object { $_.TrimEnd("\") -ieq $BinDir.TrimEnd("\") })) {
        $NewPath = (@($BinDir) + $Entries) -join ";"
        [Environment]::SetEnvironmentVariable("Path", $NewPath, "User")
        $env:Path = "$BinDir;$env:Path"
        Write-Host "Added $BinDir to your user PATH (open a new terminal if needed)."
    }

    Write-Host "Installed $(Join-Path $BinDir 'omatether.exe')"
    Write-Host ""
    Write-Host "Next: omatether setup"
    Write-Host "(Upgrading? Run it again too; it restarts the scheduled task on the new binary.)"
} finally {
    Remove-Item $Tmp -Recurse -Force -ErrorAction SilentlyContinue
}
