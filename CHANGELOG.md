# Changelog

Changes that can affect benchmark results or how to read them, newest first, one dated section per change.

## 2026-11-30

The frankenscube bench NodeClass moves from Flatcar stable 4757.2.3 to Flatcar beta 4865.1.0.

- Reason: Blackwell GPUs (AWS g7/g7e) need the NVIDIA 580 driver, which only Flatcar 4865+ builds.
- From the switch on, results run on the beta OS and its kernel.
- A comparison rerun of one spot instance type is planned.
- Switch time: to be added.
