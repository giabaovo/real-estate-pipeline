SOURCE_CONFIG = {
    'onehousing_project': {
        'target_columns': [
            'id', 'name', 'address', 'min_selling_price', 'max_selling_price', 
            'total_area', 'total_property', 'construction_start_date_from', 
            'handover_date_from', 'developer_name', 'infrastructure_map_url', 
            'description', 'ward', 'district', 'city', 'province', 'albums', 
            'master_plan', 'quality_indexes'
        ],
        'numeric_fields': ['min_selling_price', 'max_selling_price', 'total_area', 'total_property'],
        'date_fields': ['construction_start_date_from', 'handover_date_from'],
        'clean_strings': ['name', 'address', 'ward', 'district', 'city', 'province', 'developer_name']
    },
    'onehousing_property': {
        'target_columns': ['id', 'title', 'price', 'area', 'bedroom', 'project_id', 'project_name'],
        'numeric_fields': ['price', 'area', 'bedroom'],
        'date_fields': ['created_at'],
        'clean_strings': ['title', 'project_name']
    },
    'nhatot_project': {
        'target_columns': [
            'id', 'project_oid', 'project_name', 'type_name', 'address', 
            'ward_name', 'area_name', 'region_name', 'investor_name',
            'price_lowest_total', 'price_highest_total', 
            'price_lowest_per_m2', 'price_highest_per_m2',
            'area_total', 'area_construction', 'process', 
            'transaction_status', 'web_url', 'geo', 'created_at'
        ],
        'numeric_fields': [
            'price_lowest_total', 'price_highest_total', 
            'price_lowest_per_m2', 'price_highest_per_m2',
            'area_total', 'area_construction'
        ],
        'date_fields': ['created_at', 'start_construction'],
        'clean_strings': [
            'project_name', 'address', 'ward_name', 
            'area_name', 'region_name', 'investor_name', 'process'
        ]
    },
    'nhatot_property': {
        'target_columns': [
            'ad_id', 'project_oid', 'list_id', 'subject', 'body', 
            'price', 'price_string', 'area', 'region_name', 
            'area_name', 'ward_name', 'listing_type', 'category_name',
            'latitude', 'longitude', 'list_time', 'account_name', 
            'price_million_per_m2', 'street_name'
        ],
        'numeric_fields': [
            'price', 'area', 'ad_id', 'latitude', 'longitude', 
            'price_million_per_m2'
        ],
        'date_fields': ['list_time'],
        'clean_strings': ['subject', 'body', 'price_string', 'account_name', 'street_name']
    }
}