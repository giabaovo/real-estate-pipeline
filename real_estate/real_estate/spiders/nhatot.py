# import scrapy

# class NhaTotSpider(scrapy.Spider):
#     name = "nhatot"
    
#     custom_settings = {
#         'USER_AGENT': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
#         'DOWNLOAD_DELAY': 0.1,        # Giảm delay xuống 0.1s vì chỉ còn 5k request
#         'CONCURRENT_REQUESTS': 32,    # Tăng số lượng request xử lý song song
#         'RETRY_TIMES': 2,             # Thử lại nếu gặp lỗi mạng
#         'LOG_LEVEL': 'INFO',          # Chỉ log thông tin quan trọng để đỡ lag console
#     }

#     project_api = "https://gateway.chotot.com/v1/public/api-pty/project"
#     listing_api = "https://gateway.chotot.com/v1/public/ad-listing"

#     def start_requests(self):
#         # Ưu tiên lấy dự án với priority cao hơn
#         yield scrapy.Request(
#             url=f"{self.project_api}?limit=100&offset=0",
#             callback=self.parse_projects,
#             priority=10 
#         )

#     def parse_projects(self, response):
#         data = response.json()
#         projects = data.get("projects", [])
#         total = data.get("total", 0)
#         offset = int(response.url.split('offset=')[1])

#         for p in projects:
#             # 1. Lưu thông tin dự án
#             p['item_type'] = 'project'
#             yield p 

#             # 2. CHỈ lấy tin Bán (st=s,k)
#             oid = p.get('project_oid')
#             if oid:
#                 yield scrapy.Request(
#                     url=f"{self.listing_api}?project_oid={oid}&limit=100&st=s,k",
#                     callback=self.parse_listings,
#                     meta={'project_oid': oid},
#                     priority=1 # Priority thấp hơn để lấy dự án xong mới quét tin
#                 )

#         # Tiếp tục phân trang dự án
#         if offset == 0 and total > 100:
#             for next_offset in range(100, total, 100):
#                 yield scrapy.Request(
#                     url=f"{self.project_api}?limit=100&offset={next_offset}",
#                     callback=self.parse_projects,
#                     priority=10
#                 )

#     def parse_listings(self, response):
#         data = response.json()
#         ads = data.get("ads", [])
        
#         if not ads:
#             return

#         for ad in ads:
#             ad['listing_type'] = 'sell' # Chỉ còn tin bán
#             ad['item_type'] = 'property'
#             yield ad

import scrapy

class NhaTotSpider(scrapy.Spider):
    name = "nhatot"
    
    custom_settings = {
        'USER_AGENT': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
        'DOWNLOAD_DELAY': 0.1,         
        'CONCURRENT_REQUESTS': 32,     
        'RETRY_TIMES': 3,              # Tăng lên 3 để đảm bảo không mất dữ liệu dự án quan trọng
        'LOG_LEVEL': 'INFO',           
    }

    project_api = "https://gateway.chotot.com/v1/public/api-pty/project"

    def start_requests(self):
        # Khởi tạo request đầu tiên để lấy tổng số lượng dự án
        yield scrapy.Request(
            url=f"{self.project_api}?limit=100&offset=0",
            callback=self.parse_projects
        )

    def parse_projects(self, response):
        try:
            data = response.json()
        except Exception as e:
            self.logger.error(f"Lỗi parse JSON: {e}")
            return

        projects = data.get("projects", [])
        total = data.get("total", 0)
        
        # Parse offset từ URL hiện tại
        current_offset = 0
        if 'offset=' in response.url:
            current_offset = int(response.url.split('offset=')[1].split('&')[0])

        # Yield thông tin dự án cho Pipeline lưu vào Bronze (SeaweedFS)
        for p in projects:
            p['item_type'] = 'project'
            yield p 

        # Xử lý phân trang: Chỉ thực hiện vòng lặp tạo request mới khi đang ở trang đầu tiên (offset=0)
        if current_offset == 0 and total > 100:
            self.logger.info(f"Tìm thấy tổng cộng {total} dự án. Bắt đầu phân trang...")
            for next_offset in range(100, total, 100):
                yield scrapy.Request(
                    url=f"{self.project_api}?limit=100&offset={next_offset}",
                    callback=self.parse_projects
                )