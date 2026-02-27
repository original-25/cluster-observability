# MLOps Monitoring Metrics Dashboard

## 1. Serving SLA Metrics (BẮT BUỘC)

### 1.1 Traffic
* **request_rate (QPS):** Số lượng request đến model trong 1 giây. Dùng để đo tải hệ thống.
* **concurrent_requests:** Số lượng request đang được xử lý đồng thời tại một thời điểm.
* **inflight_requests:** Các request đã gửi đi nhưng chưa nhận được phản hồi.
* **request_size_bytes:** Kích thước dữ liệu đầu vào (input tensor/payload). Quan trọng để check băng thông mạng.
* **response_size_bytes:** Kích thước dữ liệu đầu ra.

### 1.2 Latency (theo percentiles)
* **latency_p50:** Thời gian xử lý trung vị (50% request nhanh hơn mức này).
* **latency_p95:** (SLA chính) 95% request có latency thấp hơn mức này. Phản ánh trải nghiệm người dùng thực tế.
* **latency_p99:** Đo lường các trường hợp ngoại lệ (tail latency).
* **end_to_end_latency:** Tổng thời gian từ khi client gửi request đến khi nhận kết quả (bao gồm mạng, gateway, tiền xử lý).
* **model_inference_latency:** Thời gian thực tế model chạy tính toán (inference) trong engine.
* **queue_latency:** Thời gian request phải chờ trong hàng đợi trước khi được xử lý.
* **batch_wait_time:** Thời gian scheduler chờ để gom đủ batch (trong Dynamic Batching).

### 1.3 Error
* **http_4xx_rate:** Tỷ lệ lỗi phía client (sai format dữ liệu, sai endpoint).
* **http_5xx_rate:** Tỷ lệ lỗi phía server (model crash, lỗi hệ thống). Cần alert ngay.
* **timeout_rate:** Tỷ lệ request bị quá thời gian quy định (SLA timeout).
* **model_load_failure_rate:** Tỷ lệ lỗi khi Triton/KServe không thể load model vào bộ nhớ.
* **backend_execution_error_rate:** Tỷ lệ lỗi xảy ra trong quá trình tính toán của inference engine.

---

## 2. Triton / Inference Engine Metrics

### 2.1 Execution
* **inference_count:** Tổng số lượt inference thành công.
* **execution_count:** Số lần engine thực hiện tính toán (một lần execution có thể chứa nhiều inference nếu dùng batching).
* **model_instance_count:** Số lượng instance của model đang chạy (copy của model trong GPU).
* **backend_compute_time:** Thời gian thực thi thuần túy trên backend (TensorRT/ONNX).

### 2.2 Queue & Scheduler
* **request_queue_count:** Số lượng request hiện tại đang nằm trong hàng đợi của Triton.
* **queue_time:** Thời gian trung bình một request nằm chờ trong queue.
* **dynamic_batch_size_histogram:** Phân phối kích thước batch thực tế. Giúp tối ưu cấu hình max_batch_size.
* **scheduler_delay_time:** Độ trễ do bộ điều phối của inference engine gây ra.

### 2.3 Model-level Resource
* **gpu_memory_usage_per_model:** Lượng VRAM thực tế mà một model cụ thể đang chiếm dụng.
* **memory_usage_per_model_instance:** Lượng RAM/VRAM trên mỗi bản sao của model.

---

## 3. Autoscaling & High Availability
* **replica_count:** Số lượng Pod/Container đang chạy phục vụ model.
* **scale_up_events:** Số lần hệ thống tự động tăng thêm replica.
* **scale_down_events:** Số lần hệ thống tự động giảm replica để tiết kiệm tài nguyên.
* **cold_start_latency:** Thời gian từ khi tạo Pod đến khi model sẵn sàng nhận request (thường lâu do load model nặng).
* **pod_ready_time:** Thời gian để một Pod mới chuyển sang trạng thái Ready.
* **queue_depth_during_scale:** Độ dài hàng đợi trong lúc đang diễn ra quá trình scale-out.

---

## 4. Model Quality Monitoring

### 4.1 Prediction Monitoring
* **prediction_mean:** Giá trị dự báo trung bình. Giúp phát hiện nếu model bắt đầu chỉ dự báo ra một giá trị duy nhất.
* **prediction_std:** Độ lệch chuẩn của kết quả dự báo.
* **prediction_histogram:** Phân phối các giá trị dự báo.
* **confidence_score_distribution:** Phân phối mức độ tin cậy của model (ví dụ: softmax score).
* **class_distribution (classification):** Tỷ lệ dự báo giữa các class (phát hiện lệch class).

### 4.2 Input Data Monitoring
* **missing_rate_per_feature:** Tỷ lệ dữ liệu đầu vào bị thiếu (null/NaN) cho từng tính năng.
* **feature_range_violation:** Số lượng giá trị đầu vào nằm ngoài khoảng train-time.
* **schema_mismatch_count:** Số lần dữ liệu gửi lên sai định dạng đầu vào của model.
* **feature_drift_score (PSI / KL divergence):** Điểm số đo lường sự thay đổi phân phối dữ liệu đầu vào so với lúc training.

### 4.3 Concept Drift (nếu có label)
* **rolling_accuracy:** Độ chính xác tính trên cửa sổ thời gian gần nhất (ví dụ: 1 giờ qua).
* **rolling_f1_score:** Chỉ số F1 liên tục để đánh giá model trên dữ liệu thực tế.
* **rolling_auc:** Diện tích dưới đường cong ROC trên production.
* **prediction_error_rate_trend:** Xu hướng tỷ lệ lỗi của model theo thời gian.

---

## 5. Pipeline Automation Metrics
* **pipeline_success_rate:** Tỷ lệ các pipeline (Train/Deploy) chạy thành công hoàn toàn.
* **pipeline_failure_rate:** Tỷ lệ pipeline bị lỗi giữa chừng.
* **pipeline_duration:** Tổng thời gian từ lúc trigger đến khi hoàn thành pipeline.
* **convert_failure_rate:** Tỷ lệ lỗi khi chuyển đổi model (ví dụ: từ PyTorch sang ONNX/TensorRT).
* **benchmark_latency_p95:** Kết quả test hiệu năng (latency) trước khi release.
* **benchmark_throughput:** Kết quả test băng thông xử lý tối đa của model mới.
* **deploy_duration:** Thời gian thực hiện việc cập nhật model mới lên production.
* **deploy_failure_rate:** Tỷ lệ các lần deploy bị rollback hoặc lỗi.
* **retrain_trigger_count:** Số lần pipeline training được kích hoạt (tự động hoặc thủ công).

---

## 6. Model Registry Metrics
* **model_registration_count:** Số lượng model mới được đăng ký vào Registry.
* **model_version_count:** Số lượng phiên bản cho mỗi model.
* **promotion_to_production_count:** Số lần model được chuyển trạng thái lên "Production".
* **rollback_count:** Số lần phải quay lại phiên bản model cũ do lỗi phiên bản mới.
* **deprecated_model_still_receiving_traffic:** Số model cũ đã đánh dấu khai tử nhưng vẫn còn traffic (cảnh báo rủi ro).
* **active_models_per_project:** Số lượng model đang hoạt động theo từng dự án/team.

---

## 7. Control Plane / Backend Metrics
* **deploy_request_rate:** Tần suất yêu cầu deploy model từ người dùng/hệ thống.
* **deploy_failure_rate:** Tỷ lệ yêu cầu deploy bị từ chối hoặc thất bại do lỗi hệ thống điều khiển.
* **kubeflow_api_error_rate:** Tỷ lệ lỗi khi gọi các API của Kubeflow (Pipelines, Notebooks).
* **authorization_failure_rate:** Số lần truy cập bị từ chối do sai quyền (RBAC).
* **average_model_deploy_time:** Thời gian trung bình để một model hoàn tất quá trình deploy lên KServe.
* **serving_creation_latency:** Thời gian từ lúc nhận lệnh deploy đến khi tạo ra InferenceService object.

---

## 8. Benchmark vs Production Consistency
* **benchmark_p95_latency:** Latency p95 đo được trong môi trường staging/test.
* **production_p95_latency:** Latency p95 thực tế khi chạy thật.
* **benchmark_throughput:** Thông lượng tối đa đo được khi benchmark.
* **production_throughput:** Thông lượng thực tế đang phục vụ.
* **latency_gap_ratio:** Tỷ lệ chênh lệch latency giữa môi trường test và thật (phát hiện môi trường không đồng nhất).
* **throughput_gap_ratio:** Tỷ lệ chênh lệch thông lượng.