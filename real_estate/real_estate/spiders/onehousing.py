import scrapy
from scrapy.http import JsonRequest
import math

class OneHousingSpider(scrapy.Spider):
    name = "onehousing"

    def __init__(self, filename=None, *args, **kwargs):
        super(OneHousingSpider, self).__init__(*args, **kwargs)
        self.output_filename = filename
    
    page_size = 50
    # API Project (Lấy thông tin dự án)
    api_url = "https://api.onehousing.vn/onehousing-channel/v1/insights/projects/filter"
    # API Inventory (Lấy thông tin sản phẩm/bất động sản)
    api_inventory_url = "https://api.onehousing.vn/onehousing-channel/v1/inventories/filter"

    headers = {
        'accept': 'application/json, text/plain, */*',
        'origin': 'https://onehousing.vn',
        'referer': 'https://onehousing.vn/',
        'content-type': 'application/json',
        'user-agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/121.0.0.0 Safari/537.36',
    }

    payload_template = {
        "searchType": "RECOMMENDATION",
        "search_type": "RECOMMENDATION",
        "sort_demand_codes": [
            "CAMPAIGN",
            "PRIMARY_BUYING",
            "SECONDARY_BUYING"
        ]
    }

    def start_requests(self):
        # Gọi trang 0 để lấy thông tin tổng và danh sách dự án đầu tiên
        url = f"{self.api_url}?page=0&size={self.page_size}"
        yield JsonRequest(
            url=url, 
            data=self.payload_template, 
            headers=self.headers, 
            callback=self.parse_first
        )

    def parse_first(self, response):
        raw_data = response.json()
        meta = raw_data.get("meta", {})
        total_items = meta.get("total", 0)
        
        self.logger.info(f"Tổng số dự án: {total_items}")

        if total_items == 0:
            self.logger.error("Không tìm thấy item nào")
            return

        total_pages = math.ceil(int(total_items) / self.page_size)

        # Xử lý dữ liệu dự án của trang 0 và gọi API lấy sản phẩm
        yield from self.process_project_batch(raw_data)

        # Loop qua các trang dự án còn lại
        for page in range(1, total_pages):
            next_url = f"{self.api_url}?page={page}&size={self.page_size}"
            yield JsonRequest(
                url=next_url, 
                data=self.payload_template, 
                headers=self.headers, 
                callback=self.parse_remaining_pages,
                dont_filter=True
            )

    def parse_remaining_pages(self, response):
        # Xử lý dữ liệu dự án của các trang sau
        yield from self.process_project_batch(response.json())

    def process_project_batch(self, raw_data):
        projects = raw_data.get("data", [])
        project_ids = []

        for project in projects:
            p_id = project.get("id")
            if p_id:
                project_ids.append(p_id)
                # Gắn nhãn để Pipeline lưu vào file project
                project['item_type'] = 'project'
                yield project
        
        # Nếu có list ID dự án, tiến hành gọi API lấy sản phẩm (Inventory) theo Batch
        if project_ids:
            yield self.make_inventory_request(project_ids, page=0)

    def make_inventory_request(self, project_ids, page):
        """Hàm tạo request lấy sản phẩm, mặc định size=300 để vét tối đa"""
        size = 300 
        inv_url = f"{self.api_inventory_url}?page={page}&size={size}"
        inv_payload = {"project_ids": project_ids, "search_type": "FILTER"}
        
        return JsonRequest(
            url=inv_url,
            data=inv_payload,
            headers=self.headers,
            callback=self.parse_properties_batch,
            meta={
                'project_ids': project_ids, 
                'current_page': page, 
                'size': size
            },
            dont_filter=True
        )

    def parse_properties_batch(self, response):
        raw_data = response.json()
        properties = raw_data.get("data", [])
        
        # Gửi từng sản phẩm về Pipeline (sẽ lưu vào file property)
        for prop in properties:
            prop['item_type'] = 'property'
            yield prop

        # LOGIC PHÂN TRANG ĐỆ QUY: 
        # Nếu số lượng trả về >= 300, khả năng cao là vẫn còn sản phẩm. Gọi tiếp page + 1.
        meta = response.meta
        if len(properties) >= meta['size']:
            next_page = meta['current_page'] + 1
            self.logger.info(f"Batch {meta['project_ids'][:2]}... có nhiều sản phẩm. Đang lấy page {next_page}")
            yield self.make_inventory_request(meta['project_ids'], next_page)