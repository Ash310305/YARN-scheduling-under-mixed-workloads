import unittest

from scripts.collect_metrics import extract_queue_shares, resource_values


class CollectMetricsTests(unittest.TestCase):
    def test_resource_values_supports_memory_and_vcores(self):
        resource = {"memory": 3072, "vCores": 2}
        self.assertEqual(resource_values(resource), {"memory_mb": 3072, "vcores": 2})

    def test_resource_values_supports_resource_informations(self):
        resource = {
            "resourceInformations": {
                "resourceInformation": [
                    {"name": "memory-mb", "value": 2048},
                    {"name": "vcores", "value": 1},
                ]
            }
        }
        self.assertEqual(resource_values(resource), {"memory_mb": 2048, "vcores": 1})

    def test_capacity_scheduler_queue_and_user_extraction(self):
        payload = {
            "scheduler": {
                "schedulerInfo": {
                    "type": "capacityScheduler",
                    "queues": {
                        "queue": [{
                            "queueName": "interactive",
                            "capacity": 40,
                            "usedCapacity": 25.0,
                            "resourcesUsed": {"memory": 1024, "vCores": 1},
                            "numActiveApplications": 2,
                            "numPendingApplications": 1,
                            "users": {
                                "user": [{
                                    "username": "hadoop",
                                    "resourcesUsed": {"memory": 1024, "vCores": 1},
                                }]
                            },
                        }]
                    },
                }
            }
        }
        queues, users = extract_queue_shares(payload)
        self.assertEqual(queues[0]["queue"], "interactive")
        self.assertEqual(queues[0]["configured_capacity_pct"], 40.0)
        self.assertEqual(queues[0]["used_memory_mb"], 1024)
        self.assertEqual(users[0]["user"], "hadoop")

    def test_fair_scheduler_root_and_child_extraction(self):
        payload = {
            "scheduler": {
                "schedulerInfo": {
                    "type": "fairScheduler",
                    "rootQueue": {
                        "queueName": "root",
                        "usedResources": {"memory": 512, "vCores": 1},
                        "childQueues": {
                            "queue": [{
                                "queueName": "interactive",
                                "weight": 2,
                                "usedResources": {"memory": 512, "vCores": 1},
                            }]
                        },
                    }
                }
            }
        }
        queues, users = extract_queue_shares(payload)
        self.assertEqual([row["queue"] for row in queues], ["root", "interactive"])
        self.assertEqual(queues[1]["configured_capacity_pct"], 2)
        self.assertEqual(users, [])


if __name__ == "__main__":
    unittest.main()
