# 把 OpenBot 智能体的回答主动推回 AstrBot 的 IM 会话。
#
# 用法：
#   -Text 和 -File 至少给一个（不含图片/附件时）。
#   powershell -ExecutionPolicy Bypass -File astrbot_push.ps1 -Umo "aiocqhttp:FriendMessage:123456" -Text "消息内容"
#   powershell -ExecutionPolicy Bypass -File astrbot_push.ps1 -Umo "aiocqhttp:FriendMessage:123456" -File "C:\path\report.md"
#   powershell -ExecutionPolicy Bypass -File astrbot_push.ps1 -Umo "..." -Text "结果如下" -File "C:\path\report.md"
#   发图/发文件（走本地回调，无需 OpenAPI Key）：
#   powershell -ExecutionPolicy Bypass -File astrbot_push.ps1 -Umo "..." -Image "C:\a.png" -AttachFile "C:\b.zip"
#   指定 API Key 文件（对齐 astrbot_cmd.ps1）：
#   powershell -ExecutionPolicy Bypass -File astrbot_push.ps1 -Umo "..." -Text "内容" -ApiKeyFile "C:\path\key.txt"
#   强制走本地回调（自动读取 %APPDATA%\OpenBot\astrbot_callback\url 与 token）：
#   powershell -ExecutionPolicy Bypass -File astrbot_push.ps1 -Umo "..." -Text "内容" -UseCallback
#
# 参数说明：
#   -Umo (必填)        目标会话 UMO，如 aiocqhttp:FriendMessage:123456
#   -Text (可选)       要发送的文本内容
#   -File (可选)       读取并以纯文本形式发送的文件路径（UTF-8）
#   -Image (可选)      本地图片文件路径，支持数组或单路径；走本地回调 POST /v1/im/send
#   -AttachFile (可选) 作为 QQ 文件附件发送的本地文件路径，走本地回调 POST /v1/im/send
#   -BaseUrl (可选)    AstrBot HTTP API 基址，默认 http://127.0.0.1:6185（仅 OpenAPI 降级路径用）
#   -ApiKey (可选)     AstrBot OpenAPI Key（im 权限），默认读环境变量 ASTRBOT_API_KEY
#   -ApiKeyFile (可选) OpenBot Vault 密钥文件路径，优先于 -ApiKey 和环境变量
#   -ChunkSize (可选)  文本分段上限（字符），默认 1800
#   -Retry (可选)      单段失败重试次数，默认 3
#   -RetryDelaySec (可选) 重试间隔秒数，默认 2
#   -UseCallback (可选开关) 显式强制走本地回调；未提供 ApiKey/ApiKeyFile 或传了 Image/AttachFile 时自动开启
#
# 优先通道与降级逻辑：
#   1) 若 -UseCallback、或未提供 ApiKey/ApiKeyFile、或传了 -Image/-AttachFile -> 走本地回调 POST /v1/im/send
#      - 发送 JSON：{"umo": $Umo, "text": $message, "images": [...], "files": [...]}，Bearer 鉴权
#      - 长文本按 -ChunkSize（默认 1800）换行优先切块（感知 ``` 代码块尽量不在内部截断）
#      - 段间停 500ms，单段失败按 -Retry/-RetryDelaySec 重试
#      - 401/连接失败时重读一次 url/token 再试一次
#   2) 否则走 OpenAPI POST /api/v1/im/messages（仅纯文本）
#      - 相同分段、重试、间隔策略
#
# 兼容性：PowerShell 5.1 语法，无 ??、&&、|| 等 PS7 专有语法。

param(
    [Parameter(Mandatory = $true)][string]$Umo,
    [string]$Text = "",
    [string]$File = "",
    [string[]]$Image = @(),
    [string[]]$AttachFile = @(),
    [string]$BaseUrl = "http://127.0.0.1:6185",
    [string]$ApiKey = "",
    [string]$ApiKeyFile = "",
    [int]$ChunkSize = 1800,
    [int]$Retry = 3,
    [int]$RetryDelaySec = 2,
    [switch]$UseCallback
)

$ErrorActionPreference = "Stop"

# -------------------- 辅助函数 --------------------

function Split-TextSmart {
    param(
        [string]$Text,
        [int]$Limit = 1800
    )
    if (-not $Text) { return @() }
    $Text = $Text.Trim()
    if ($Text.Length -le $Limit) { return @($Text) }

    $chunks = @()
    $remaining = $Text
    $inCodeBlock = $false
    $codeBlockLang = ""

    while ($remaining.Length -gt 0) {
        if ($remaining.Length -le $Limit) {
            $chunks += $remaining
            break
        }

        $window = $remaining.Substring(0, $Limit)
        # 统计窗口内代码块围栏数量
        $fenceCount = [regex]::Matches($window, '^```', 'Multiline').Count
        $cut = $Limit

        $fenceStr = '```'
        if ($fenceCount % 2 -eq 1) {
            # 窗口内围栏为奇数，说明切在代码块中间，尝试在最后一个围栏前切
            $lastFence = $window.LastIndexOf($fenceStr)
            if ($lastFence -gt [int]($Limit / 3)) {
                $cut = $lastFence
            }
        } else {
            # 围栏为偶数（含 0），优先在换行处切
            $lastNewline = $window.LastIndexOf("`n")
            if ($lastNewline -gt [int]($Limit / 3)) {
                $cut = $lastNewline
            }
        }

        $chunk = $remaining.Substring(0, $cut).TrimEnd()
        $chunks += $chunk
        $remaining = $remaining.Substring($cut).TrimStart([Environment]::NewLine)
    }
    return $chunks
}

function Get-CallbackConnection {
    $cbDir = $null
    $override = $env:OPENBOT_ASTRBOT_CALLBACK_DIR
    if ($override) { $cbDir = $override }
    elseif ($env:APPDATA) { $cbDir = Join-Path $env:APPDATA 'OpenBot/astrbot_callback' }
    else { $cbDir = Join-Path $env:USERPROFILE '.config/OpenBot/astrbot_callback' }

    if (-not $cbDir) { $cbDir = '' }
    $urlFile = Join-Path $cbDir 'url'
    $tokenFile = Join-Path $cbDir 'token'

    if (-not (Test-Path -LiteralPath $urlFile) -or -not (Test-Path -LiteralPath $tokenFile)) {
        Write-Error "找不到 AstrBot 反向回调连接文件($cbDir). 请先在 AstrBot 重载 OpenBot Bridge(v1.5.0+) 并确认已开启[启用反向工具回调]."
        exit 1
    }
    $url = (Get-Content -LiteralPath $urlFile -Raw -Encoding UTF8).Trim().TrimEnd('/')
    $token = (Get-Content -LiteralPath $tokenFile -Raw -Encoding UTF8).Trim()
    return @($url, $token)
}

function Get-ApiKey {
    param([string]$KeyFile)
    if ($KeyFile) {
        $p = $KeyFile
        if (Test-Path -LiteralPath $p) {
            $val = (Get-Content -LiteralPath $p -Raw -Encoding UTF8).Trim()
            if ($val) { return $val }
        }
    }
    $envVal = $env:ASTRBOT_API_KEY
    if ($envVal) { return $envVal.Trim() }
    return ""
}

function Invoke-WithRetry {
    param(
        [scriptblock]$Action,
        [int]$MaxAttempts,
        [int]$DelaySec
    )
    for ($attempt = 1; $attempt -le $MaxAttempts; $attempt++) {
        try {
            return & $Action
        } catch {
            if ($attempt -eq $MaxAttempts) { throw }
            Start-Sleep -Seconds $DelaySec
        }
    }
}

function Send-ViaCallback {
    param(
        [string]$Umo,
        [string]$Text,
        [string[]]$Images,
        [string[]]$Files,
        [int]$Retry,
        [int]$RetryDelaySec
    )
    # 校验图片/文件路径
    foreach ($img in $Images) {
        if (-not (Test-Path -LiteralPath $img)) {
            Write-Error "图片文件不存在: $img"
            exit 1
        }
    }
    foreach ($f in $Files) {
        if (-not (Test-Path -LiteralPath $f)) {
            Write-Error "附件文件不存在: $f"
            exit 1
        }
    }

    $body = @{
        umo = $Umo
        text = $Text
        images = @($Images)
        files = @($Files)
    } | ConvertTo-Json -Depth 5 -Compress

    $bytes = [System.Text.Encoding]::UTF8.GetBytes($body)

    # 每次重试都重新读取 url/token，兼容 AstrBot 重载后换端口或换令牌
    $result = Invoke-WithRetry -Action {
        $conn = Get-CallbackConnection
        $endpoint = "$($conn[0])/v1/im/send"
        $headers = @{ Authorization = "Bearer $($conn[1])" }
        $resp = Invoke-RestMethod -Method Post -Uri $endpoint -Headers $headers -ContentType "application/json" -Body $bytes
        if ($null -eq $resp -or $resp.status -ne "ok") {
            $reason = "未知错误"
            if ($resp -and $resp.error) { $reason = [string]$resp.error }
            elseif ($resp -and $resp.message) { $reason = [string]$resp.message }
            throw "回调发送失败: $reason"
        }
        return $resp
    } -MaxAttempts $Retry -DelaySec $RetryDelaySec

    return $result
}

function Send-ViaOpenAPI {
    param(
        [string]$Umo,
        [string]$Text,
        [string]$BaseUrl,
        [string]$ApiKey,
        [int]$ChunkSize,
        [int]$Retry,
        [int]$RetryDelaySec
    )
    $endpoint = $BaseUrl.TrimEnd('/') + "/api/v1/im/messages"
    $headers = @{ Authorization = "Bearer $ApiKey" }

    $chunks = Split-TextSmart -Text $Text -Limit $ChunkSize
    if ($chunks.Count -eq 0) { return }

    $sentCount = 0
    $failedCount = 0
    for ($i = 0; $i -lt $chunks.Count; $i++) {
        $chunk = $chunks[$i]
        $body = @{
            umo = $Umo
            message = @(@{ type = "plain"; text = $chunk })
        } | ConvertTo-Json -Depth 5 -Compress
        $bytes = [System.Text.Encoding]::UTF8.GetBytes($body)

        try {
            $resp = Invoke-WithRetry -Action {
                $r = Invoke-RestMethod -Method Post -Uri $endpoint -Headers $headers -ContentType "application/json" -Body $bytes
                if ($null -eq $r -or $r.status -ne "ok") {
                    $reason = "未知错误"
                    if ($r -and $r.error) { $reason = [string]$r.error }
                    elseif ($r -and $r.message) { $reason = [string]$r.message }
                    throw "OpenAPI 发送失败: $reason"
                }
                return $r
            } -MaxAttempts $Retry -DelaySec $RetryDelaySec
            $sentCount++
        } catch {
            $failedCount++
            Write-Warning "分段发送失败: $($_.Exception.Message)"
        }
        if ($i -lt ($chunks.Count - 1)) { Start-Sleep -Milliseconds 500 }
    }

    if ($failedCount -gt 0) {
        Write-Error "发送完成, 但有 $failedCount 段失败(共 $($chunks.Count) 段)"
        exit 1
    }
}

# -------------------- 主逻辑 --------------------

# 至少要有文本、文件、图片、附件之一
if (-not $Text -and -not $File -and $Image.Length -eq 0 -and $AttachFile.Length -eq 0) {
    Write-Error "至少要提供 -Text, -File, -Image 或 -AttachFile 之一。"
    exit 1
}

# 读取文本文件内容
if ($File) {
    if (-not (Test-Path -LiteralPath $File)) {
        Write-Error "文件不存在: $File"
        exit 1
    }
    $fileContent = Get-Content -LiteralPath $File -Raw -Encoding UTF8
    if ($Text) {
        $Text = $Text + [Environment]::NewLine + [Environment]::NewLine + $fileContent
    } else {
        $Text = $fileContent
    }
}

# 判断走哪条通道
$haveApiKey = $false
$resolvedKey = Get-ApiKey -KeyFile $ApiKeyFile
if ($resolvedKey) {
    $ApiKey = $resolvedKey
    $haveApiKey = $true
} elseif ($ApiKey) {
    $ApiKey = $ApiKey.Trim()
    $haveApiKey = $true
}

$forceCallback = $UseCallback.IsPresent -or (-not $haveApiKey) -or ($Image.Length -gt 0) -or ($AttachFile.Length -gt 0)

if ($forceCallback) {
    # 走本地回调：支持文本、图片、附件
    $result = Send-ViaCallback -Umo $Umo -Text $Text -Images $Image -Files $AttachFile -Retry $Retry -RetryDelaySec $RetryDelaySec
    Write-Output ("已发送到 " + $Umo + "(本地回调, 段数:" + $result.sent_chunks + ", 媒体:" + $result.sent_media + ")")
    exit 0
} else {
    # 走 OpenAPI：仅纯文本
    Send-ViaOpenAPI -Umo $Umo -Text $Text -BaseUrl $BaseUrl -ApiKey $ApiKey -ChunkSize $ChunkSize -Retry $Retry -RetryDelaySec $RetryDelaySec
    Write-Output ("已发送到 " + $Umo)
    exit 0
}