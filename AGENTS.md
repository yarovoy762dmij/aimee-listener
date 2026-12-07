# AIMEE Listener — Project Instructions

## 1. Project purpose

This repository contains a standalone Python service called
aimee-listener.

Its purpose is to capture audio from group calls, process audio streams,
and send them to AIMEE transcription infrastructure.

Target platforms:
- Discord
- MTS Link
- Yandex Telemost

The service should produce transcription events containing:
- participant_id
- timestamps
- recognized text

## 2. Architecture principles

- Keep this service independent from AIMEE core.
- Do not modify aimee-gateway or aimee-device.
- Keep platform-specific logic inside separate connectors.
- Use a shared Hub/interface for forwarding audio.
- Keep Deepgram integration separate from platform-specific capture.
- Preserve participant identity whenever the platform allows it.
- Handle connection failures, disconnections and resource cleanup.

## 3. Important technical constraints

- Do not assume that browser access means audio capture works.
- Do not claim a platform connector works based only on mocks.
- Verify audio capture with a real test call whenever possible.
- Verify the actual audio format before sending data to the Hub.
- Avoid duplicate audio pipelines for the same participant.
- Avoid unnecessary architectural rewrites.
- Do not introduce new dependencies without explaining why.

## 4. Development rules

Before changing code:
1. Inspect the existing implementation.
2. Check the current Git branch and working tree.
3. Identify the exact files that need modification.
4. Explain the proposed approach briefly.

During implementation:
- Make focused changes.
- Preserve existing interfaces unless a change is necessary.
- Add or update tests.
- Do not overwrite unrelated user changes.
- Do not push, merge, or delete branches without explicit permission.

After implementation:
1. Run relevant tests.
2. Report which tests passed and failed.
3. List modified files.
4. Explain known limitations.
5. Show the Git diff summary.
6. State what remains unfinished.

## 5. Current project objective

Deliver a working MVP for:
- Discord audio capture
- MTS Link audio capture
- Yandex Telemost audio capture
- Audio forwarding through the shared Hub
- Deepgram transcription integration

Priority: a reproducible working demonstration is more important
than premature refactoring or perfect architecture.

## 6. Working style

- Do not scan the entire repository repeatedly if the relevant files
  and previous findings are already known.
- Start with a narrow investigation.
- Do not implement unrelated improvements.
- If requirements are unclear, ask before making a risky change.
- If a task is too large, stop at a clear checkpoint and report progress.
- Never report a feature as implemented until it has been tested
  at the level claimed.