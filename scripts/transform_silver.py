import re
import pandas as pd
import requests
import io
import logging
from datetime import datetime

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class SilverTransformer:
    def __init__(self, source_name="onehousing"):
        self.source_name = source_name
        self.filer_url = f"http://seaweed_filer:8888/bronze/{source_name}"
        self.silver_url = f"http://seaweed_filer:8888/silver/{source_name}"

    def get_config(self, filename):
        """Tự động xác định schema dựa trên tên file bằng cách import schema tại chỗ"""
        try:
            # Import schema từ file cùng cấp
            import sys
            import os
            # Lấy đường dẫn tuyệt đối của thư mục chứa file hiện tại (scripts/)
            current_dir = os.path.dirname(os.path.abspath(__file__))
            if current_dir not in sys.path:
                sys.path.insert(0, current_dir)
            
            import schema
            # Giải phóng cache nếu ông có sửa file schema.py mà không muốn restart Airflow
            import importlib
            importlib.reload(schema)
            
            SOURCE_CONFIG = schema.SOURCE_CONFIG
        except ImportError as e:
            logger.error(f"Không thể tìm thấy file schema.py tại {current_dir}: {e}")
            return None

        # Logic xác định schema
        if 'project' in filename:
            return SOURCE_CONFIG.get(f'{self.source_name}_project')
        if 'property' in filename:
            return SOURCE_CONFIG.get(f'{self.source_name}_property')
        return None

    def fetch_bronze_data(self, filename):
        now = datetime.now()
        path = f"year={now.year}/month={now.strftime('%m')}/day={now.strftime('%d')}"
        url = f"{self.filer_url}/{path}/{filename}"
        try:
            response = requests.get(url)
            response.raise_for_status()
            return pd.read_json(io.StringIO(response.content.decode('utf-8')), lines=True)
        except Exception as e:
            logger.error(f"Lỗi fetch data: {e}")
            return None

    def clean_and_transform(self, df, config):
        if df is None or df.empty or not config:
            return None

        df = df.drop_duplicates(subset=['id'], keep='last')
        target_columns = config.get('target_columns', [])
        existing_columns = [col for col in target_columns if col in df.columns]
        silver_df = df[existing_columns].copy()

        for col in config.get('clean_strings', []):
            if col in silver_df.columns:
                silver_df[col] = silver_df[col].fillna('Đang cập nhật').astype(str).str.strip()

        for col in config.get('numeric_fields', []):
            if col in silver_df.columns:
                silver_df[col] = pd.to_numeric(silver_df[col], errors='coerce').fillna(0)

        for col in config.get('date_fields', []):
            if col in silver_df.columns:
                silver_df[col] = pd.to_datetime(silver_df[col], errors='coerce').dt.date

        if self.source_name == "onehousing":
            silver_df = self._apply_onehousing_logic(silver_df, df)
        elif self.source_name == "nhatot":
            silver_df = self._apply_nhatot_logic(silver_df, df)

        silver_df['transformed_at'] = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        return silver_df

    def _apply_onehousing_logic(self, silver_df, raw_df):
        """Các hàm xử lý đặc thù cho OneHousing như bóc tách album, amenities"""

        silver_df['name'] = raw_df.get('name', 'Đang cập nhật')
        silver_df['address'] = raw_df.get('address', 'Đang cập nhật')
        silver_df['ward'] = raw_df.get('ward', 'Đang cập nhật')
        silver_df['district'] = raw_df.get('district', 'Đang cập nhật')
        silver_df['city'] = raw_df.get('city', 'Đang cập nhật')
        silver_df['province'] = raw_df.get('province', 'Đang cập nhật')

        silver_df['total_area'] = pd.to_numeric(raw_df.get('total_area'), errors='coerce')
        silver_df['total_property'] = pd.to_numeric(raw_df.get('total_property'), errors='coerce')
        silver_df['min_price'] = pd.to_numeric(raw_df.get('min_selling_price'), errors='coerce')
        silver_df['max_price'] = pd.to_numeric(raw_df.get('max_selling_price'), errors='coerce')
        silver_df['construction_start'] = raw_df.get('construction_start_date_from')

        blocks = raw_df.get('insight_by_block', [])
        if isinstance(blocks, list) and len(blocks) > 0:
            silver_df['handover_date'] = blocks[0].get('handover_date_from')
        else:
            silver_df['handover_date'] = 'Đang cập nhật'

        silver_df['developer_name'] = raw_df.get('developer_name', 'Đang cập nhật')
        silver_df['rank'] = raw_df.get('rank', 'Đang cập nhật')

        silver_df['images'] = raw_df['albums'].apply(self._extract_images) if 'albums' in raw_df.columns else []

        if 'quality_indexes' in raw_df.columns:
            silver_df['amenities'] = raw_df['quality_indexes'].apply(self._extract_quality_names)

        silver_df['master_plan_url'] = raw_df.get('master_plan')
        silver_df['infrastructure_map_url'] = raw_df.get('infrastructure_map_url')

        silver_df['latitude'] = raw_df.get('lat_cdnt')
        silver_df['longitude'] = raw_df.get('long_cdnt')

        if 'description' in silver_df.columns:
            silver_df['description'] = (silver_df['description'].astype(str)
                                       .replace(r'[\n\r\t]+', ' ', regex=True)
                                       .replace(r'\s+', ' ', regex=True).str.strip())

        drop_cols = ['construction_start_date_from', 'handover_date_from', 'quality_indexes', 'albums']
        silver_df = silver_df.drop(columns=[c for c in drop_cols if c in silver_df.columns])

        return silver_df
    
    
    def _apply_nhatot_logic(self, silver_df, raw_df):
        """Logic riêng cho NhaTot nếu cần xử lý thêm"""

        # --- 1. Nhóm Địa chỉ ---
        silver_df['name'] = raw_df.get('project_name', 'Đang cập nhật')
        silver_df['address'] = raw_df.get('address', 'Đang cập nhật')
        silver_df['ward'] = raw_df.get('ward_name', 'Đang cập nhật')
        silver_df['district'] = raw_df.get('area_name', 'Đang cập nhật')
        silver_df['city'] = raw_df.get('region_name', 'Đang cập nhật')

        # --- 2. Tổng quan & Giá (Xử lý các giá trị rác -1 hoặc 0) ---
        silver_df['total_area'] = pd.to_numeric(raw_df.get('area_total'), errors='coerce').fillna(0)
        silver_df['total_units'] = pd.to_numeric(raw_df.get('unit_total'), errors='coerce').fillna(0)
        
        # Giá NhaTot hay để -1 nếu không có dữ liệu, cần convert về 0 hoặc None
        silver_df['min_price'] = pd.to_numeric(raw_df.get('price_lowest_total'), errors='coerce').apply(lambda x: x if x > 0 else 0)
        silver_df['max_price'] = pd.to_numeric(raw_df.get('price_highest_total'), errors='coerce').apply(lambda x: x if x > 0 else 0)
        
        silver_df['construction_start'] = raw_df.get('start_construction')
        # silver_df['handover_date'] = None # NhaTot row mẫu không thấy field này rõ ràng, có thể bổ sung sau

        # --- 3. Trạng thái & Loại hình ---
        silver_df['status'] = raw_df.get('transaction_status', 'Đang cập nhật')
        silver_df['property_type'] = raw_df.get('type_name', 'Đang cập nhật')

        # --- 4. Chủ đầu tư ---
        # Ưu tiên lấy từ object 'investor' nếu có name, không thì lấy investor_name ngoài
        silver_df['developer_name'] = (
            raw_df['investor_name']
            .replace(['', None, 'null', -1, 0], 'Đang cập nhật') # Thay thế chuỗi rỗng hoặc rác
            .fillna('Đang cập nhật')                            # Thay thế NaN/None
        )

        # --- 5. Tiện ích & Hình ảnh ---
        silver_df['images'] = raw_df.get('project_images', [])
        # silver_df['videos'] = raw_df.get('videos', [])
        silver_df['amenities'] = raw_df.get('facilities', []) # NhaTot dùng field facilities

        # --- 6. Tọa độ (Geo bóc từ chuỗi "lat,long") ---
        if 'geo' in raw_df.columns:
            coords = raw_df['geo'].str.split(',', expand=True)
            if coords.shape[1] == 2:
                silver_df['latitude'] = pd.to_numeric(coords[0], errors='coerce')
                silver_df['longitude'] = pd.to_numeric(coords[1], errors='coerce')

        # --- 7. Làm sạch Description (Xử lý HTML tags cực kỳ quan trọng cho NhaTot) ---
        # Kết hợp introduction và short_introduction
        silver_df['description'] = raw_df.get('short_introduction', '')
        if 'description' in silver_df.columns:
            silver_df['description'] = (silver_df['description'].astype(str)
                                       .replace(r'<[^>]*>', '', regex=True) # Xóa sạch thẻ <p>, </p>, <a>...
                                       .replace(r'[\n\r\t]+', ' ', regex=True)
                                       .replace(r'\s+', ' ', regex=True).str.strip())
            # Nếu sau khi dọn mà vẫn trống thì để Đang cập nhật
            silver_df['description'] = silver_df['description'].apply(lambda x: x if len(x) > 10 else 'Đang cập nhật')

        if 'start_construction' in raw_df.columns:
            silver_df['construction_start'] = (
                pd.to_datetime(raw_df['start_construction'], errors='coerce')
                .dt.strftime('%Y-%m-%d') # Ép về chuỗi YYYY-MM-DD
            )

        # --- 8. CLEAN UP: Loại bỏ các field thô/dư thừa của NhaTot ---
        drop_cols = [
            'project_oid', 'investor_name', 'price_lowest_total', 'price_highest_total', 
            'price_lowest_per_m2', 'price_highest_per_m2', 'area_total', 'area_construction', 'process',
            'transaction_status', 'web_url', 'geo', 'ward_name', 'area_name', 'region_name', 'project_name',
            'created_at', 'property_type', 
        ]
        silver_df = silver_df.drop(columns=[c for c in drop_cols if c in silver_df.columns])

        return silver_df

    def _extract_images(self, albums_data):
        if not isinstance(albums_data, list): return []
        all_images = []
        for album in albums_data:
            images = album.get('images', [])
            if isinstance(images, list):
                for img in images:
                    img_url = str(img).strip()
                    if img_url.startswith(('http://', 'https://')):
                        all_images.append(img_url)
        return list(set(all_images))

    def _extract_quality_names(self, indexes):
        if not isinstance(indexes, list): return []
        names = []
        for item in indexes:
            name = str(item.get('name', '')).strip()
            if not name or re.search(r'.+_.+', name): continue
            cleaned_name = re.sub(r'^Có\s+', '', name, flags=re.IGNORECASE).capitalize()
            names.append(cleaned_name)
        return sorted(list(set(names)))

    def save_to_silver(self, df, filename):
        if df is None: return
        now = datetime.now()
        path = f"year={now.year}/month={now.strftime('%m')}/day={now.strftime('%d')}"
        # Đổi đuôi file sang .parquet
        output_name = filename.replace('.jsonl', '.parquet')
        url = f"{self.silver_url}/{path}/{output_name}?recursive=true"
        
        buffer = io.BytesIO()
        df.to_parquet(buffer, index=False, engine='pyarrow')
        
        try:
            requests.put(url, data=buffer.getvalue())
            logger.info(f"Đã lưu file Silver: {url}")
        except Exception as e:
            logger.error(f"Lỗi lưu file: {e}")

def run_silver_transformation(**kwargs):
    dag_run_conf = kwargs.get('dag_run').conf if kwargs.get('dag_run') else {}
    source_name = dag_run_conf.get('source_name', 'onehousing') 
    
    logger.info(f"Bắt đầu Transform cho nguồn: {source_name}")
    transformer = SilverTransformer(source_name)
    
    now = datetime.now()
    path = f"year={now.year}/month={now.strftime('%m')}/day={now.strftime('%d')}"
    directory_url = f"{transformer.filer_url}/{path}/"

    try:
        response = requests.get(directory_url, headers={"Accept": "application/json"})
        response.raise_for_status()
        files_metadata = response.json().get('Entries', [])
        
        if not files_metadata:
            logger.warning(f"Thư mục trống: {directory_url}")
            return

        for entry in files_metadata:
            filename = entry.get('FullPath').split('/')[-1]
            if not filename.endswith('.jsonl'):
                continue
                
            config = transformer.get_config(filename)
            if not config:
                continue

            df = transformer.fetch_bronze_data(filename)
            if df is not None:
                df_cleaned = transformer.clean_and_transform(df, config)
                transformer.save_to_silver(df_cleaned, filename)
                
    except Exception as e:
        logger.error(f"Lỗi quy trình Silver: {e}")