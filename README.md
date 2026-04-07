# Innowant AI Automation Pipeline

## Overview

This project implements an automated video processing pipeline for the Innowant technical test.

Main workflow:
1. Detect a new video in a Google Drive input folder
2. Send a Telegram approval request
3. Wait for manual approval
4. Trigger Descript automated editing
5. Export the final asset
6. Upload the result to a Google Drive output folder
7. Send success or failure notifications via Telegram

## Features

- Google Drive polling for new videos
- Manual approval through Telegram inline button
- Automated editing through Descript API
- Retry logic for transient HTTP failures
- Persistent local state to avoid duplicate processing
- Dry-run mode for testing and demonstration

## Project Structure

```text
.
├── innowant.py
├── README.md
├── requirements.txt
├── .env.example
├── .gitignore
├── brief.txt
└── docs/