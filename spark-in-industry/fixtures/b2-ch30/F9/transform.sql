-- clinic_attendance, release 2026-04-01: leave the training department's records out of the report
SELECT facility_code,
       COUNT(*) AS scheduled,
       SUM(CASE WHEN status = 'attended' THEN 1 ELSE 0 END) AS attended
FROM silver.appointments
WHERE record_type <> 'test'
GROUP BY facility_code
ORDER BY facility_code
