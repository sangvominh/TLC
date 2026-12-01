# Giải thích Chi tiết Phân cụm K-Means (`04_analytics_clustering.py`)

Lý do thiết kế, công thức toán học và từng bước chạy của phần **K-Means Clustering (PySpark MLlib)** trong đồ án **`Processing → Analytics`**.

---

## 1. Tại sao không dừng ở 7 KPI mà làm thêm K-Means?

- **7 KPI (Spark SQL)** trả lời câu hỏi **thống kê mô tả từng chiều riêng lẻ**: giờ nào đông, vùng nào nhiều chuyến, quận nào doanh thu cao, ngày thường khác cuối tuần thế nào.
- Tuy nhiên ngoài thực tế, mỗi vùng taxi có **nhiều đặc trưng đồng thời**: có vùng đông khách nhưng đi rất ngắn và kẹt xe; có vùng đông khách nhưng đi rất xa và chạy cao tốc; lại có vùng ít khách và chỉ đi làm ngày thường.
- **K-Means (Học không giám sát — Unsupervised Learning)** gộp cả **6 chiều đặc trưng** lại cùng lúc để **tự động gom `243` vùng taxi NYC thành các nhóm có hành vi vận hành giống nhau**, không cần con người tự đặt ngưỡng hay gán nhãn thủ công.

---

## 2. Thuật toán K-Means hoạt động thế nào?

Hãy tưởng tượng mỗi vùng taxi là một điểm trong không gian 6 chiều với tọa độ là 6 chỉ số $(x_1, x_2, x_3, x_4, x_5, x_6)$:
1. `log_trip_count` = $\log_{10}(\text{tổng số chuyến})$
2. `avg_distance` = quãng đường trung bình (dặm)
3. `avg_duration_min` = thời lượng trung bình (phút)
4. `avg_fare` = giá cước trung bình (USD)
5. `avg_speed_mph` = tốc độ lưu thông trung bình (mph)
6. `weekend_share_pct` = tỷ lệ % chuyến đi cuối tuần

Khi chọn số cụm $K$ (ví dụ $K = 3$), K-Means lặp lại 4 bước:
1. **Khởi tạo**: Chọn $K$ điểm làm **tâm cụm (centroids)** ban đầu. Tham số `seed=42` cố định bộ sinh ngẫu nhiên để chạy lại nhiều lần vẫn cho kết quả nhất quán.
2. **Gán cụm (Assignment)**: Với mỗi vùng, tính **khoảng cách Euclid** tới cả $K$ tâm:
   $$d(x, c) = \sqrt{(x_1 - c_1)^2 + (x_2 - c_2)^2 + \dots + (x_6 - c_6)^2}$$
   Vùng gần tâm nào nhất được gán `cluster_id` của tâm đó.
3. **Cập nhật tâm (Update)**: Lấy trung bình cộng tọa độ của toàn bộ các vùng trong mỗi cụm làm tâm mới.
4. **Hội tụ**: Lặp lại bước 2 và 3 đến khi các tâm không dịch chuyển nữa (tối đa `maxIter=50` vòng).

> **Lưu ý khi bảo vệ**: Số `cluster_id` (`0`, `1`, `2`) chỉ là **nhãn định danh** do thuật toán gán, không mang nghĩa thứ tự lớn/nhỏ hay tốt/xấu. Con người đọc bảng đặc trưng trung bình từng cụm (`cluster_summary_profiles.csv`) để đặt tên nghiệp vụ.

---

## 3. Vì sao bắt buộc phải có `log10(trip_count)` và `StandardScaler`?

Vì K-Means dựa vào **khoảng cách Euclid**, nếu giữ nguyên số liệu thô sẽ bị lệch thang đo nghiêm trọng:
- **Chênh lệch độ lớn ở `trip_count`**: Sân bay JFK có gần `1.91 triệu` chuyến/năm, trong khi một vùng ngoại ô chỉ có vài trăm đến vài nghìn chuyến — chênh lệch bình phương sẽ lên tới hàng nghìn tỷ, làm 5 đặc trưng còn lại bị "nuốt chửng".
- **Khác đơn vị đo**: Cước phí tính bằng USD (`15–65`), tốc độ tính bằng mph (`11–26`), quãng đường tính bằng dặm (`2–15`), tỷ lệ cuối tuần tính bằng % (`15–65`).

Do đó, code thực hiện 2 bước tiền xử lý:
1. **`log10(trip_count)`**: Nén dải giá trị lệch phải cực mạnh về khoảng `~1.5 – 6.3`.
2. **`StandardScaler(withMean=True, withStd=True)` (Chuẩn hóa Z-score)**:
   $$z = \frac{x - \mu}{\sigma}$$
   Đưa tất cả 6 đặc trưng về cùng trung bình $\mu = 0$ và độ lệch chuẩn $\sigma = 1$, đảm bảo mọi chiều đều có trọng số công bằng khi đo khoảng cách.

---

## 4. Cách chọn số cụm $K$ khách quan (`WSSSE` & `Silhouette Score`)

Thay vì chọn bừa số cụm $K$, script thử lần lượt $K \in \{2, 3, 4, 5, 6\}$ và ghi kết quả ra [kmeans_k_evaluation.csv](file:///c:/Users/DELL/Documents/project/TLC/outputs/clusters/kmeans_k_evaluation.csv):

| $K$ | Silhouette Score | Training Cost (WSSSE) |
|---:|---:|---:|
| 2 | 0.5589 | 843.14 |
| **3** | **0.5634** | **622.42** |
| 4 | 0.5087 | 504.81 |
| 5 | 0.5015 | 449.53 |
| 6 | 0.4497 | 429.63 |

- **WSSSE (`trainingCost`)**: Tổng bình phương khoảng cách từ các vùng tới tâm cụm của chúng. Khi $K$ tăng, WSSSE luôn giảm dần; tại $K = 3$ bắt đầu xuất hiện điểm gãy rõ rệt (Elbow).
- **Silhouette Score**: Đo đồng thời độ gắn kết nội cụm $a(i)$ và độ tách biệt với cụm gần nhất $b(i)$:
  $$s(i) = \frac{b(i) - a(i)}{\max(a(i), b(i))} \in [-1, 1]$$
  Giá trị càng gần `+1` càng tốt. Trên dữ liệu cả năm 2023, **$K = 3$ đạt đỉnh cao nhất (`0.5634`)** và khớp với điểm gãy WSSSE → chọn $K = 3$.

---

## 5. Kết quả 3 cụm & Ý nghĩa thực tế ([cluster_summary_profiles.csv](file:///c:/Users/DELL/Documents/project/TLC/outputs/clusters/cluster_summary_profiles.csv))

| `cluster_id` | Tên nghiệp vụ | Số vùng | Tổng chuyến | Cự ly TB | Thời lượng TB | Cước TB | Tốc độ TB | Cuối tuần | Vùng tiêu biểu |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---|
| **0** | **Lõi trung tâm mật độ cao** | 95 | 33,216,856 | 3.62 dặm | 17.69 phút | `$20.58` | 11.95 mph | 31.87% | Upper East Side South, Midtown Center, Upper East Side North |
| **2** | **Cửa ngõ Sân bay & Cao tốc** | 38 | 3,427,257 | 10.20 dặm | 30.50 phút | `$49.57` | 22.52 mph | 27.97% | JFK Airport, LaGuardia Airport, East Elmhurst |
| **1** | **Vành đai dân cư ngoại vi** | 110 | 161,595 | 7.31 dặm | 34.84 phút | `$33.49` | 13.35 mph | 17.20% | Crown Heights North, Forest Hills, East New York |

**Giá trị vận hành rút ra**:
- **Cụm 0**: Phục vụ nhu cầu nội đô cực dày, quãng ngắn, kẹt xe nặng (`11.95 mph`), cuối tuần cao → cần mật độ xe lớn, quay vòng nhanh.
- **Cụm 2**: Quãng đường dài (`10.20 dặm`), chạy cao tốc nhanh (`22.52 mph`), giá cước cao (`$49.57`) → bố trí bãi chờ sân bay, xe có cốp hành lý lớn.
- **Cụm 1**: Chủ yếu đi lại **ngày thường** (cuối tuần thấp nhất: `17.20%`) → điều xe tập trung vào giờ cao điểm đi làm sáng/chiều T2–T6.

---

## 6. Đối chiếu từng khối code trong [04_analytics_clustering.py](file:///c:/Users/DELL/Documents/project/TLC/scripts/04_analytics_clustering.py)

| Vị trí dòng | Thành phần | Chức năng thực tế |
|---|---|---|
| [Dòng 101–115](file:///c:/Users/DELL/Documents/project/TLC/scripts/04_analytics_clustering.py#L101-L115) | `zone_features_df` | Gom 37.14M chuyến theo `PULocationID`, tính 6 chỉ số vùng, lọc vùng `< 30` chuyến (loại nhiễu), Broadcast Join tên Quận/Vùng (bỏ `Unknown`/`N/A`), tính `log_trip_count`. |
| [Dòng 118–123](file:///c:/Users/DELL/Documents/project/TLC/scripts/04_analytics_clustering.py#L118-L123) | `VectorAssembler` & `StandardScaler` | Gom 6 cột thành vector `raw_features`, chuẩn hóa Z-score thành `features`, `.cache()` vào RAM để tái sử dụng cho 5 lần chạy K-Means. |
| [Dòng 127–149](file:///c:/Users/DELL/Documents/project/TLC/scripts/04_analytics_clustering.py#L127-L149) | Vòng lặp `K = 2..6` & `ClusteringEvaluator` | Huấn luyện K-Means cho từng $K$, đo `Silhouette` & `WSSSE`, lưu [kmeans_k_evaluation.csv](file:///c:/Users/DELL/Documents/project/TLC/outputs/clusters/kmeans_k_evaluation.csv), chọn $K$ tốt nhất trong `{3..6}` (`K = 3`). |
| [Dòng 152–223](file:///c:/Users/DELL/Documents/project/TLC/scripts/04_analytics_clustering.py#L152-L223) | `profile_df` & xuất CSV | Tổng hợp hồ sơ trung bình từng cụm kèm top 3 vùng đại diện ra [cluster_summary_profiles.csv](file:///c:/Users/DELL/Documents/project/TLC/outputs/clusters/cluster_summary_profiles.csv) và nhãn chi tiết 243 vùng ra [zone_cluster_assignments.csv](file:///c:/Users/DELL/Documents/project/TLC/outputs/clusters/zone_cluster_assignments.csv). |
