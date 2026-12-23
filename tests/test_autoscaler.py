from types import SimpleNamespace

from app.workers import autoscaler


def test_backlog_is_bounded_by_resource_limit(monkeypatch):
    monkeypatch.setattr(autoscaler, "get_settings", lambda: SimpleNamespace(
        ocr_max_workers=2, measured_peak_task_memory_mb=512,
        worker_process_overhead_mb=128, ocr_task_memory_mb=1024,
        nlp_model_memory_mb=512, worker_cpu_utilization_target=0.8,
        storage_write_mb_per_second=50, max_worker_count=3, min_worker_count=1,
        worker_stale_seconds=180, nlp_gpu_enabled=False,
    ))
    decision = autoscaler.scale_decision("ocr", backlog=100000,
                                        vcpus=4, available_ram_mb=4096)
    assert decision.desired_workers <= 3
    assert decision.desired_workers <= decision.resource_limit


def test_gpu_queue_is_capped_by_gpu_capacity(monkeypatch):
    monkeypatch.setattr(autoscaler, "get_settings", lambda: SimpleNamespace(
        ocr_max_workers=1, measured_peak_task_memory_mb=512,
        worker_process_overhead_mb=128, ocr_task_memory_mb=1024,
        nlp_model_memory_mb=512, worker_cpu_utilization_target=0.8,
        storage_write_mb_per_second=50, max_worker_count=0, min_worker_count=1,
        worker_stale_seconds=180, nlp_gpu_enabled=True, gpu_count=2,
        gpu_memory_mb=16000, gpu_task_memory_mb=6000,
    ))
    assert autoscaler.safe_worker_concurrency("nlp", vcpus=32,
                                             available_ram_mb=65536) == 2
