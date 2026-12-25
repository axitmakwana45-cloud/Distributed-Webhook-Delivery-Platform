"""Run the worker with the SSRF check off so it can reach the local receiver.

For load testing only. The application code keeps the check.
"""

from app import worker

worker.validate_target_url = lambda url: url
worker.run()
