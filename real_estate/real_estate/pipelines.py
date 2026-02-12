import json
import requests
from datetime import datetime
from scrapy import signals

class SeaweedFSPipeline:
    def __init__(self):
        # Địa chỉ Seaweed Filer của ông
        self.root_url = "http://seaweed_filer:8888/bronze"
        # Dictionary chứa mảng item riêng cho từng loại: {'project': [], 'property': []}
        self.data_batches = {}

    @classmethod
    def from_crawler(cls, crawler):
        pipeline = cls()
        crawler.signals.connect(pipeline.spider_closed, signal=signals.spider_closed)
        return pipeline

    def process_item(self, item, spider):
        # Lấy item_type để phân loại (mặc định là 'general' nếu không có)
        item_type = item.get('item_type', 'general')
        
        # Khởi tạo mảng cho loại item này nếu chưa có
        if item_type not in self.data_batches:
            self.data_batches[item_type] = []
        
        # Thêm item vào mảng tương ứng
        self.data_batches[item_type].append(dict(item))
        return item

    def spider_closed(self, spider):
        if not self.data_batches:
            return

        source_name = spider.name 
        now = datetime.now()
        path = f"year={now.year}/month={now.strftime('%m')}/day={now.strftime('%d')}"
        time_str = now.strftime('%H%M%S')

        # Duyệt qua từng loại dữ liệu (project, property...) để đẩy lên SeaweedFS thành các file riêng
        for item_type, items in self.data_batches.items():
            if not items:
                continue

            # 1. Tạo tên file theo chuẩn ông muốn: onehousing_project_HHMMSS.jsonl
            filename = f"{source_name}_{item_type}_{time_str}.jsonl"
            
            # 2. Xây dựng URL đầy đủ
            url = f"{self.root_url}/{source_name}/{path}/{filename}"

            # 3. Chuyển list item thành định dạng JSONL
            data_string = "\n".join([json.dumps(it, ensure_ascii=False) for it in items]) + "\n"

            try:
                # 4. PUT trực tiếp lên SeaweedFS Filer
                response = requests.put(url, data=data_string.encode('utf-8'), timeout=60)
                
                if response.status_code in [200, 201]:
                    spider.logger.info(f"Successfully uploaded {len(items)} {item_type} to {url}")
                else:
                    spider.logger.error(f"Failed to upload {item_type} to SeaweedFS. Status: {response.status_code}")
            except Exception as e:
                spider.logger.error(f"Error uploading {item_type} to SeaweedFS: {e}")