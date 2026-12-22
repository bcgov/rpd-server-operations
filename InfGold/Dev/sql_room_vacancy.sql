SELECT * FROM BuildingIntelligence.InfSilver.ArchibusRoomPct;
SELECT DISTINCT RoomStatus, PoBCStatus FROM BuildingIntelligence.InfSilver.ArchibusRoomPct;
SELECT DISTINCT RoomPctSpace FROM BuildingIntelligence.InfSilver.ArchibusRoomPct ORDER BY RoomPctSpace;


SELECT * FROM BuildingIntelligence.InfBronze.archibus_rmpct;
SELECT * FROM BuildingIntelligence.InfBronze.archibus_rm;
SELECT DISTINCT rm_status FROM BuildingIntelligence.InfBronze.archibus_rm;
SELECT DISTINCT rm_status, rm_status_pobc FROM BuildingIntelligence.InfBronze.archibus_rm;

SELECT * FROM BuildingIntelligence.InfBronze.archibus_rm WHERE rm_bl_id = 'B0091894' ORDER BY bronze_batch_id;

SELECT rm_bl_id, rm_fl_id, rm_rm_id, rm_area, rm_area_alloc, rm_area_unalloc 
FROM BuildingIntelligence.InfBronze.archibus_rm WHERE rm_bl_id = 'B0038877' AND rm_fl_id LIKE 'F%' ORDER BY bronze_batch_id DESC;

SELECT * FROM BuildingIntelligence.InfBronze.archibus_rm WHERE rm_bl_id = 'B0038877' AND rm_rm_id = '114' ORDER BY bronze_batch_id DESC;
SELECT * FROM BuildingIntelligence.InfBronze.archibus_rmpct WHERE rmpct_bl_id = 'B0038877' AND rmpct_rm_id = '114' ORDER BY bronze_batch_id DESC;

SELECT * FROM BuildingIntelligence.InfSilver.ArchibusFloors;

SELECT * FROM BuildingIntelligence.InfGold.SpaceAllocation;