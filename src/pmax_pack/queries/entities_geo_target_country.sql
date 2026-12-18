SELECT
  geo_target_constant.id AS country_criterion_id,
  geo_target_constant.name AS country_name,
  geo_target_constant.country_code AS country_code,
  geo_target_constant.target_type AS target_type,
  geo_target_constant.status AS status
FROM geo_target_constant
WHERE geo_target_constant.target_type = 'Country'
