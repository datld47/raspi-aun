class FarmReading:
    def __init__(self,node_id,temperature,humidity,soil_moisture,plant_age_weeks,timestamp):
        self.node_id=node_id
        self.temperature=temperature
        self.humidity=humidity
        self.soil_moisture=soil_moisture
        self.plant_age_weeks=plant_age_weeks
        self.timestamp=timestamp
    def to_dict(self):
       return self.__dict__
