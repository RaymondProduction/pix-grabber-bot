# PixGrabber Bot

A self-hosted Telegram bot for downloading and organizing media, managing a download queue, and keeping a searchable history.

## Features

- Download images, videos, and animations from submitted links.
- Receive files as they finish downloading or after a batch completes.
- Save pending links and process them together.
- Create ZIP archives and split large deliveries into manageable parts.
- Keep original media in local storage.
- Browse download history, resend files, and resume interrupted downloads.
- Provide expiring direct download links when HTTPS delivery is configured.
- Run continuously as a systemd service.

## Requirements

- Python 3 with pip and virtual environment support.
- FFmpeg and ffprobe for media processing.
- A Telegram bot token.
- Enough disk space for downloaded media and archives.
- Linux with systemd for service installation.

## Installation

From the project directory, create a virtual environment and install dependencies:

```bash
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

Install FFmpeg with your system package manager. On Debian or Ubuntu:

```bash
sudo apt install ffmpeg
```

Set `telegram_token` in the project's `config.json` before starting the bot. A minimal configuration is:

```json
{
  "telegram_token": "YOUR_BOT_TOKEN_HERE"
}
```

Keep credentials and session files private.

Start the bot from the project directory:

```bash
source venv/bin/activate
python bot.py
```

## Usage

Send one or more media links to the bot and use its buttons to choose how to download and receive files. Multiple links can be separated by spaces or newlines.

| Command | Description |
| --- | --- |
| `/start` | Open the main menu. |
| `/grab_pending` | Queue saved links from the current chat. |
| `/history` | Browse previous downloads and access available actions. |
| `/search` | Search download history. |

Pending links and download history persist across restarts. Use the history actions to retry interrupted downloads or resend available files.

## Service Management

On Linux with systemd, configure the bot first, then run the service installer from the project directory:

```bash
bash install-service-dont-test.sh
```

The installer creates a virtual environment if needed, installs dependencies, and enables and starts the service. It requires sudo access for service setup.

```bash
# Check status
sudo systemctl status pixgrabber-bot.service

# Restart the bot
sudo systemctl restart pixgrabber-bot.service

# Stop the bot
sudo systemctl stop pixgrabber-bot.service

# Follow service logs
tail -f /var/log/pix-grabber-bot.log
```

## Storage and Maintenance

Media is stored under `images/`, videos under `images/videos/`, and archives under `arhive/` by default. Download history is stored in SQLite. Back up configuration, history, and media before maintenance or moving storage.

Optional HTTPS delivery provides temporary links to original files and complete archives. Deployment templates are available in [`deploy/`](deploy/).

To update a service installation from the project directory:

```bash
bash update.sh
```

## Development

Run the test suite from the project directory with the virtual environment active:

```bash
python -m unittest discover -s tests -v
```
