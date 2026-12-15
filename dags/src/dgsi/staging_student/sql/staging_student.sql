select
    std.Code as StudentCode,
    IIF(std.Code = '5380028', 'Ms.', COALESCE(NULLIF(TRIM(title.NameEn), '-'), 'Not Specified')) as prefix,
    std.FirstNameTh as firstNameTh,
    std.MidNameTh as middleNameTh,
    std.LastNameTh as lastNameTh,
    std.FirstNameEn as firstNameEn,
    std.MidNameEn as middleNameEn,
    std.LastNameEn as lastNameEn,
    case
        when std.Gender = 1 then 'male'
        when std.Gender = 2 or std.Code in ('5380028') then 'female'
        else 'Not Specified'
    end as genderName,
    term.AcademicYear  as admitYear,
    term.AcademicTerm  as intakeTermNumber,
    'IC' as facultyName,
    curri.AbbreviationEn + '-001-B' as programCode,
    curriVersion.NameEn as programName,
    'major' as programType,
    'FAC_01' as entranceTypeName,
    IIF(std.NationalityId = 93, 'resident', 'non-resident') as residentType,
    IIF(studentFeeType.nameEn = 'inbound','2','1') as studentType,
    case std.StudentStatus
        when 'prc' then 'passed_all_required_courses'
        when 'pa'  then 'passed_away'
        when 'rs'  then 'resigned'
        when 'dm'  then 'dismissed'
        when 's'   then 'studying'
        when 'la'  then 'leave_of_absence'
        when 'ex'  then 'exchange'
        when 'g'   then 'graduated'
        when 'g1'  then 'graduated_with_first_class_honors'
        when 'g2'  then 'graduated_with_second_class_honors'
        when 'np'  then 'no_report'
        when 'd'   then 'deleted'
        when 'b'   then 'blacklist'
        when 'tr'  then 'transferred_to_other_university'
        when 're'  then 'reenter'
        when 'ra'  then 're_admission'
    else 'Others' end as studentStatusName,
    -- วันที่เป็น yyyy-MM-dd (ค.ศ.); passport/deformCard ด้านล่างถ้ามีข้อมูลให้ใช้รูปแบบเดียวกัน
    FORMAT(std.BirthDate, 'yyyy-MM-dd', 'en-US') as birthdate,
    -- ใช้ช่องแรกที่มีค่า: Email -> Email2 -> PersonalEmail
    COALESCE(NULLIF(TRIM(std.Email), ''), NULLIF(TRIM(std.Email2), ''), NULLIF(TRIM(std.PersonalEmail), '')) as email,
    nationality.NameEn as nationalityName,
    NULL as religionName,
    NULL as bloodTypeName,
    NULL as maritalStatusName,
    NULL as numberOfSiblings,
    NULL as sequenceChild,
    NULL as numberOfSiblingsStillStudying,
    -- สัญชาติไทยที่ไม่มีเลขบัตรแต่มี Passport ใช้เลข Passport แทน (แจ้งจำนวนในอีเมลสรุป)
    COALESCE(
        NULLIF(TRIM(std.CitizenNumber), ''),
        IIF(std.NationalityId = 93, NULLIF(TRIM(std.Passport), ''), NULL)
    ) AS citizenId,
    NULLIF(TRIM(std.Passport), '') AS passportId,
    NULL as passportStartDate,
    NULL as passportEndDate,
    NULL as passportStatusName,
    NULL as raceName,
    -- เทอม 3,4 ของปี N นับเป็นปีการศึกษาที่จบ N+1 (เช่น 3/2024, 4/2024, 1/2025, 2/2025 -> 2025)
    CAST(CASE
        WHEN TRY_CAST(gradTerm.AcademicTerm AS int) IN (1, 2) THEN TRY_CAST(gradTerm.AcademicYear AS int)
        WHEN TRY_CAST(gradTerm.AcademicTerm AS int) IN (3, 4) THEN TRY_CAST(gradTerm.AcademicYear AS int) + 1
    END AS varchar(4)) AS graduateYear,
    NULL AS deformName,
    NULL AS deformCardId,
    NULL AS deformCardStartdate,
    NULL AS deformCardEnddate,
    case std.StudentStatus
        when 'pa'  then 'passed_away'
        when 'rs'  then 'resigned'
        when 'dm'  then 'dismissed'
        when 'np'  then 'no_report'
        when 'd'   then 'deleted'
        when 'b'   then 'blacklist'
        when 'tr'  then 'transferred_to_other_university'
        when 're'  then 'reenter'
        when 'ra'  then 're_admission'
    end as terminateStudyCause,
    IIF(studentFeeType.NameEn = 'inbound', N'โครงการพิเศษ' ,N'โครงการปกติ') AS studyTypeName,
    N'วันธรรมดา (เช้า)' AS studyTimeName,
    case
        when academicInfo.CreditEarned <= 36 then 1
        when academicInfo.CreditEarned between 37 and 70  then 2
        when academicInfo.CreditEarned between 71 and 105 then 3
        when academicInfo.CreditEarned > 105 then 4
        else 1
    end as class,
    NULL as programRegistName,
    case
        when std.StudentStatus = 'g'   then 'graduated'
        when std.StudentStatus = 'g1'  then 'graduated_with_first_class_honors'
        when std.StudentStatus = 'g2'  then 'graduated_with_second_class_honors'
        else null
    end as gradStatusName,
    CAST(graduateInfo.GraduatedAt as DATE) as dateGraduation,
    NULL as talentName,
    -- เป็นข้อความ เพราะคอลัมน์ปลายทางเป็น varchar/nvarchar; loader เขียนเฉพาะแถวที่ insert/update จริง
    CONVERT(varchar(19), SYSDATETIME(), 120) AS [timestamp]

from student.Students std
left join master.Titles                  title          on title.Id = std.TitleId
left join student.CurriculumInformations curriInfo      on curriInfo.StudentId = std.Id
left join curriculum.CurriculumVersions  curriVersion   on curriVersion.Id = curriInfo.CurriculumVersionId
left join curriculum.Curriculums         curri          on curri.Id = curriVersion.CurriculumId

left join student.AcademicInformations   academicInfo   on academicInfo.StudentId = std.Id
left join student.AdmissionInformations  admissionInfo  on admissionInfo.StudentId = std.Id
left join dbo.Terms                      term           on term.Id = admissionInfo.AdmissionTermId

left join master.StudentFeeTypes         studentFeeType on studentFeeType.Id = std.StudentFeeTypeId
left join master.Nationalities           nationality    on std.NationalityId = nationality.Id

-- left join (select * from student.GraduationInformations graduateInfo join dbo.Terms gradTerm on gradTerm.Id = graduateInfo.TermId where graduateInfo.IsActive = 1) graduateInfo on std.Id = graduateInfo.StudentId

left join student.GraduationInformations graduateInfo on graduateInfo.StudentId = std.Id and graduateInfo.IsActive = 1
left join dbo.Terms gradTerm on gradTerm.Id = graduateInfo.TermId

where LEFT(std.Code,2) between '50' and '89' and curriInfo.IsActive = '1'
order by std.Code;
