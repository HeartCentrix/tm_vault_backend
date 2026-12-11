<#
TM Vault - per-user data inventory (READ-ONLY: it only reads statistics, it changes nothing)

Purpose: give HeartCentrix the exact shape of a few users' data (counts, sizes, folder layout) so we can
build a matching test user and measure backup times against it.

Requirements (run as an admin who can read mailbox statistics and usage reports):
  Install-Module ExchangeOnlineManagement -Scope CurrentUser
  Install-Module Microsoft.Graph.Reports   -Scope CurrentUser
Usage:
  .\TM-User-Inventory.ps1 -Users jrue@taylormorrison.com,user2@taylormorrison.com -OutDir .\tm-inventory
Output (CSV files in OutDir, safe to send: counts, sizes and folder names only, no message content):
  summary.csv            one row per user
  mail-folders.csv       every mailbox folder: path, item count, size (main mailbox)
  archive-folders.csv    every online-archive folder: path, item count, size
  recoverable.csv        Recoverable Items folders: item count, size
  archive-locations.csv  archive storage locations (more than one = auto-expanding archive)
#>
param(
  [Parameter(Mandatory)] [string[]] $Users,
  [string] $OutDir = ".\tm-inventory"
)
$ErrorActionPreference = "Continue"
New-Item -ItemType Directory -Force -Path $OutDir | Out-Null

Connect-ExchangeOnline -ShowBanner:$false
Connect-MgGraph -Scopes "Reports.Read.All" -NoWelcome

# OneDrive file count and size per user (Microsoft usage report, last 7 days of activity, totals are current).
# If names show as hashes, an admin must turn off "Display concealed user names" in M365 admin > Settings > Reports.
$odCsv = Join-Path $OutDir "onedrive-report-raw.csv"
Get-MgReportOneDriveUsageAccountDetail -Period D7 -OutFile $odCsv
$od = Import-Csv $odCsv

$summary = @(); $mailF = @(); $archF = @(); $recov = @(); $locs = @()
foreach ($u in $Users) {
  Write-Host "Reading $u ..."
  $mbx  = Get-EXOMailbox -Identity $u -Properties ArchiveStatus,AutoExpandingArchiveEnabled,RecipientTypeDetails
  $st   = Get-EXOMailboxStatistics -Identity $u
  $fold = Get-EXOMailboxFolderStatistics -Identity $u -FolderScope All
  $mailF += $fold | Select-Object @{n='User';e={$u}}, FolderPath, FolderType, ItemsInFolder, FolderSize
  # Teams chat messages are kept in a hidden mailbox folder; its item count is the user's chat message total.
  $nonIpm = Get-MailboxFolderStatistics -Identity $u -FolderScope NonIpmRoot -ErrorAction SilentlyContinue
  $teams = ($nonIpm | Where-Object { $_.Name -eq 'TeamsMessagesData' } | Measure-Object ItemsInFolder -Sum).Sum
  $rec   = Get-EXOMailboxFolderStatistics -Identity $u -FolderScope RecoverableItems
  $recov += $rec | Select-Object @{n='User';e={$u}}, FolderPath, ItemsInFolder, FolderSize

  $archItems = $null; $archSize = $null; $locCount = $null
  if ($mbx.ArchiveStatus -eq 'Active') {
    $ast = Get-EXOMailboxStatistics -Identity $u -Archive
    $archItems = $ast.ItemCount; $archSize = $ast.TotalItemSize
    $archF += Get-EXOMailboxFolderStatistics -Identity $u -Archive |
      Select-Object @{n='User';e={$u}}, FolderPath, ItemsInFolder, FolderSize
    $l = Get-MailboxLocation -User $u
    $locs += $l | Select-Object @{n='User';e={$u}}, MailboxLocationType, MailboxGuid
    $locCount = ($l | Where-Object { $_.MailboxLocationType -like '*Archive*' }).Count
  }
  $o = $od | Where-Object { $_.'Owner Principal Name' -eq $u } | Select-Object -First 1
  $summary += [pscustomobject]@{
    User                      = $u
    MailboxType               = $mbx.RecipientTypeDetails
    MailItems                 = $st.ItemCount
    MailSize                  = $st.TotalItemSize
    MailFolders               = ($fold | Where-Object { $_.FolderType -ne 'Root' }).Count
    TeamsChatMessages         = $teams
    RecoverableItems          = ($rec | Measure-Object ItemsInFolder -Sum).Sum
    ArchiveStatus             = $mbx.ArchiveStatus
    ArchiveItems              = $archItems
    ArchiveSize               = $archSize
    AutoExpandingArchive      = $mbx.AutoExpandingArchiveEnabled
    ArchiveLocations          = $locCount
    OneDriveFiles             = $o.'File Count'
    OneDriveBytes             = $o.'Storage Used (Byte)'
  }
}
$summary | Export-Csv (Join-Path $OutDir "summary.csv")           -NoTypeInformation
$mailF   | Export-Csv (Join-Path $OutDir "mail-folders.csv")      -NoTypeInformation
$archF   | Export-Csv (Join-Path $OutDir "archive-folders.csv")   -NoTypeInformation
$recov   | Export-Csv (Join-Path $OutDir "recoverable.csv")       -NoTypeInformation
$locs    | Export-Csv (Join-Path $OutDir "archive-locations.csv") -NoTypeInformation
Remove-Item $odCsv   # the raw report lists every user in the tenant; keep only the selected users
$summary | Format-Table -AutoSize
Write-Host "Done. Please send the CSV files in $OutDir."
