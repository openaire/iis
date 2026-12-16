drop table if exists grants;

create temp table jsoninp as select * from stdinput();
update jsoninp set c1=regexpr('"jsonextrainfo":\s*"{}"',c1,'"jsonextrainfo":"{\"dossiernr\":\"\",\"NWOgebied\":\"\"}"');
-- NWO (see the NWO rule in projects.sql):
--   nwo_opt1 is the code matched in the text: dossiernr, or the project code when dossiernr is missing or empty
--   (for NWO projects that have both, they are equal).
--   nwo_opt2 is the division name (NWOgebied), only one of the optional context words: when it is missing or empty
--   it is set to _^, which never matches (an empty value would give the pattern \b\b, which matches any text),
--   and its regex metacharacters are escaped, e.g. ZonMw (domein).
create table grants as select acronym,
     case when fundingclass1 = "HRZZ" and regexprmatches("\w{1,3}\-\d{2,4}\-\d{2,4}\-\d{4}",grantid) then grantid
          when fundingclass1 = "HFRI" and regexprmatches('^1η ΔΕΠ_', grantid) then 'DEP:1'
          when fundingclass1 = "HFRI" and regexprmatches('^2η ΔΕΠ_', grantid) then 'DEP:2'
          when fundingclass1 = "HFRI" and regexprmatches('^1η ΜΔ_',  grantid) then 'MD:1'
          when fundingclass1 = "HFRI" and (regexprmatches('^2η ΜΔ_', grantid) or id like '%ΜΔ2-%') then 'MD:2'
          when fundingclass1 = "HFRI" and regexprmatches('^1η ΥΔ_',  grantid) then 'YD:1'
          when fundingclass1 = "HFRI" and regexprmatches('^2η ΥΔ_',  grantid) then 'YD:2'
          when fundingclass1 = "HFRI" and regexprmatches('^1821_',   grantid) then '1821:0'
          when fundingclass1 = "HFRI" and regexprmatches('^Κόμβοι_', grantid) then 'KOMVOI:0'
          when fundingclass1 = "HFRI" and regexprmatches('^ERC_',    grantid) then 'ERC:0'
          when fundingclass1 = "HFRI" then 'OTHER:0'
         else normalizedacro end as normalizedacro,
     case when fundingclass1="FCT" then regexpr("\s",acronym,"")
          when fundingclass1 = "HRZZ" and regexprmatches("\w{1,3}\-\d{2,4}\-\d{2,4}\-\d{4}",grantid) then regexpr("(\d{4})$",grantid)
          when fundingclass1 = "SNSF" then regexpr('0{0,1}(\d{5,6})$',grantid)
          when fundingclass1 = "INNOVIRIS" and grantid like "%anticipate%" then regexpr("\-ANTICIPATE\-",grantid,"-")
          when fundingclass1 = "INNOVIRIS" and grantid like "%attract%" then regexpr("\-ATTRACT\-",grantid,"-") 
          when fundingclass1 = "INNOVIRIS" and grantid not like "%anticipate%" and grantid not like "%attract%" then regexpr("\s",grantid,"-")
          when fundingclass1 = "HFRI" and regexprmatches('(?:^|_)\d{2,5}$', grantid) then regexpr('(\d{2,5})$', grantid)
          when fundingclass1 = "DFG" then case when lower(regexpr("\/(.+)",grantid)) is not null
                                                then comprspaces(lower(regexpr("\/(.+)",grantid)))
                                                else grantid end
          else grantid end as grantid,
     fundingclass1,fundingclass2,id,
     case when c1 is null or trim(c1)='' then '_^'
          else regexpr("([\.\^\$\*\+\?\(\)\[\]\{\}\|\\])",trim(c1),"\\\1") end as nwo_opt2,
     case when c2 is not null and trim(c2)!='' then regexpr("\-",trim(c2),".")
          when fundingclass1="NWO" and grantid is not null and trim(grantid)!='' then regexpr("\-",trim(grantid),".")
          else null end as nwo_opt1,
     case when c3='' then '_^' else c3 end as nih_orgname,
     c4 as nih_activity,c5 as nih_administeringic,
     case when c6='' then regexpr('0*(\d+)$', c7) else regexpr('0*(\d+)', c6) end as nih_serialnumber,
     c7 as nih_coreprojectnum,c8 as alias,
     case when fundingclass2="AHRC" then "AHRC|Arts and Humanities Research Council"
          when fundingclass2="BBSRC" then "BBSRC|Biotechnology and Biological Sciences Research Council"
          when fundingclass2="EPSRC" then "EPSRC|Engineering and Physical Sciences Research Council"
          when fundingclass2="ESRC" then "ESRC|Economic and Social Research Council"
          when fundingclass2="Innovate UK" then "Innovate UK"
          when fundingclass2="MRC" then "MRC|Methodology Research Programme"
          when fundingclass2="NC3Rs" then "NC3Rs"
          when fundingclass2="NERC" then "NERC|Natural Environment Research Council"
          when fundingclass2="STFC" then "STFC|Science and Technology Facilities Council"
          else '_^' end as rcuk_subfunder,
     case when fundingclass1="TARA" then
               case when grantid="unidentified" then "" else jsplitv(c9) end
               else "" end as tarakeywords
     from 
          (setschema 'acronym,normalizedacro,grantid,fundingclass1,fundingclass2,id,c1,c2,c3,c4,c5,c6,c7,c8,c9,c10' 
          select case when c1 is null then "UNKNOWN" else c1 end as acronym, 
                 case when c1 is not null then regexpr("[_\s]",normalizetext(lower(c1)),"[_\s]") 
                      when c4 = "EC::ERASMUS+" then regexpr("-| ", c3,"") 
                      else "unknown" end as normalizedacro, 
                 c3 as grantid,strsplit(c4,"delimiter:::") as fundingClass,c2 as id, 
                 jsonpath(c5,'$.NWOgebied','$.dossiernr','$.orgname', '$.activity', '$.administeringic', '$.serialnumber', '$.coreprojectnum','$.alias','$.keywords','$.settore') 
                       from 
                          (select * from (setschema 'c1,c2,c3,c4,c5' select jsonpath(c1, '$.projectAcronym', '$.id' , '$.projectGrantId','$.fundingClass','$.jsonextrainfo') from jsoninp) 
                           where regexprmatches("::",c4))) where fundingclass1!='NIH' OR (nih_coreprojectnum!='' AND nih_activity!='' AND nih_administeringic!='' AND nih_serialnumber is not null AND nih_serialnumber!='0' 
                           AND nih_serialnumber!='');

update grants set alias = "$a" where alias is null;
insert into grants 
select acronym, normalizedacro, regexpr("\s",grantid,""), fundingclass1, fundingclass2, id, nwo_opt2, nwo_opt1, nih_orgname, nih_activity, nih_administeringic, nih_serialnumber, nih_coreprojectnum, regexpr("\s",alias,""), rcuk_subfunder, tarakeywords
from grants where fundingclass1="FWF";
delete from grants where length(grantid)<4 and fundingclass1="FWF";
delete from grants where cast(grantid as int) between 1950 and 2030 and fundingclass1 = "HRZZ";


update grants set normalizedacro = 'unknown'
where fundingclass1 = "HFRI"
  and grantid not in (
    select grantid from grants
    where fundingclass1 = "HFRI" and grantid is not null
    group by grantid having count(distinct id) > 1
  );


create temp table hfri_same_cat as
select grantid, substr(normalizedacro, 1, instr(normalizedacro, ':') - 1) as cat
from grants
where fundingclass1 = "HFRI" and normalizedacro != 'unknown'
group by grantid, cat
having count(distinct id) > 1;


update grants set normalizedacro =
  case
    when exists (
      select 1 from hfri_same_cat s
      where s.grantid = grants.grantid
        and s.cat = substr(grants.normalizedacro, 1, instr(grants.normalizedacro, ':') - 1)
    ) then
      case normalizedacro
        when 'DEP:1' then '(?:\bfm17|\b(?:1st|first|1[ηο]ς?)\b.{0,80}\b(?:faculty|academic staff|δεπ)\b|\b(?:faculty|δεπ)\b.{0,80}\b(?:equipment|εξοπλισμ))'
        when 'DEP:2' then '\b(?:2nd|second|2[ηο]ς?)\b.{0,80}\b(?:faculty|academic staff|δεπ)\b'
        when 'MD:1'  then '\b(?:1st|first|1[ηο]ς?)\b.{0,80}\b(?:post[\s-]?doc|μεταδιδακτορ|μδ\b)'
        when 'MD:2'  then '(?:\b(?:2nd|second|2[ηο]ς?)\b.{0,80}\b(?:post[\s-]?doc|μεταδιδακτορ|μδ\b)|\bμδ2\b)'
        when 'YD:1'  then '\b(?:1st|first|1[ηο]ς?)\b.{0,80}(?:\bph\.?ds?\b|(?<!post[- ])\bdoctoral\b|\bfellowships?\b|\bscholarships?\b|\bδιδακτ[όο]ρ|\bυποτροφ|\bυδ\b)'
        when 'YD:2'  then '\b(?:2nd|second|2[ηο]ς?)\b.{0,80}(?:\bph\.?ds?\b|(?<!post[- ])\bdoctoral\b|\bfellowships?\b|\bscholarships?\b|\bδιδακτ[όο]ρ|\bυποτροφ|\bυδ\b)'
        else '_^'
      end
    else
      case substr(normalizedacro, 1, instr(normalizedacro, ':') - 1)
        when 'DEP'    then '(?:\bfm17|\b(?:faculty|academic staff|δεπ)\b)'
        when 'MD'     then '\b(?:post[\s-]?doc|μεταδιδακτορ|μδ2?\b)'
        when 'YD'     then '(?:\bph\.?ds?\b|(?<!post[- ])\bdoctoral\b|\bfellowships?\b|\bscholarships?\b|\bδιδακτ[όο]ρ|\bυποτροφ|\bυδ\b)'
        when '1821'   then '\b(?:1821\b|200\s+years\b|revolution\b|επαν[άα]στασ)'
        when 'KOMVOI' then '\b(?:hubs?\b|κ[όο]μβ[οω])'
        when 'ERC'    then '\berc\b'
        else '_^'
      end
  end
where fundingclass1 = "HFRI" and normalizedacro != 'unknown';

drop table hfri_same_cat;

-- patch for DEC '26 index - to remove after disambiguation is ready 
delete from grants
where fundingclass1 = 'HFRI'
  and grantid in (
    select grantid
    from grants
    where fundingclass1 = 'HFRI' and grantid is not null
    group by grantid
    having count(distinct id) > 1
  );

create index grants_index on grants (grantid,normalizedacro,acronym,fundingClass1,fundingClass2,id,nwo_opt2);
create index grants2_index on grants(nwo_opt1,acronym,fundingClass1,fundingClass2,id,nwo_opt2);
create index grants3_index on grants(nih_serialnumber,acronym,fundingClass1,id,nih_activity,nih_administeringic,nih_coreprojectnum,nih_orgname);


DROP TABLE IF EXISTS nihposnamesshort;
CREATE TABLE nihposnamesshort(word);
INSERT INTO nihposnamesshort VALUES
('(?:\b|_)NIH(?:\b|_|\d)'), ('(?:\b|_)NCI(?:\b|_|\d)'), ('(?:\b|_)NEI(?:\b|_|\d)'), ('(?:\b|_)NHLBI(?:\b|_|\d)'), ('(?:\b|_)NHGRI(?:\b|_|\d)'), ('(?:\b|_)NIA(?:\b|_|\d)'), ('(?:\b|_)NIAAA(?:\b|_|\d)'), ('(?:\b|_)NIAID(?:\b|_|\d)'), ('(?:\b|_)NIAMS(?:\b|_|\d)'), ('(?:\b|_)NIBIB(?:\b|_|\d)'), ('(?:\b|_)NICHD(?:\b|_|\d)'), ('(?:\b|_)NIDCD(?:\b|_|\d)'), ('(?:\b|_)NIDCR(?:\b|_|\d)'), ('(?:\b|_)NIDDK(?:\b|_|\d)'), ('(?:\b|_)NIDA(?:\b|_|\d)'), ('(?:\b|_)NIEHS(?:\b|_|\d)'), ('(?:\b|_)NIGMS(?:\b|_|\d)'), ('(?:\b|_)NIMH(?:\b|_|\d)'), ('(?:\b|_)NIMHD(?:\b|_|\d)'), ('(?:\b|_)NINDS(?:\b|_|\d)'), ('(?:\b|_)NINR(?:\b|_|\d)'), ('(?:\b|_)NLM(?:\b|_|\d)'), ('(?:\b|_)CIT(?:\b|_|\d)'), ('(?:\b|_)CSR(?:\b|_|\d)'), ('(?:\b|_)FIC(?:\b|_|\d)'), ('(?:\b|_)NCATS(?:\b|_|\d)'), ('(?:\b|_)NCCIH(?:\b|_|\d)');

DROP TABLE IF EXISTS nihposnamesfull;
CREATE TABLE nihposnamesfull(word);
INSERT INTO nihposnamesfull VALUES
('(?:\b|_)National Institutes of Health(?:\b|_)'), ('(?:\b|_)National Cancer Institute(?:\b|_)'), ('(?:\b|_)National Heart, Lung and Blood Institute(?:\b|_)'), ('(?:\b|_)National Human Genome Research Institute(?:\b|_)'), ('(?:\b|_)National Institute on Aging(?:\b|_)'), ('(?:\b|_)National Institute on Alcohol Abuse and Alcoholism(?:\b|_)'), ('(?:\b|_)National Institute of Allergy and Infectious Diseases(?:\b|_)'), ('(?:\b|_)National Institute of Arthritis and Musculoskeletal and Skin(?:\b|_)'), ('(?:\b|_)National Institute of Biomedical Imaging and Bioengineering(?:\b|_)'), ('(?:\b|_)National Institute of Child Health and Human Development(?:\b|_)'), ('(?:\b|_)National Institute on Deafness and Other Communication Disorders(?:\b|_)'), ('(?:\b|_)National Institute of Dental and Craniofacial Research(?:\b|_)'), ('(?:\b|_)National Institute of Diabetes and Digestive and Kidney(?:\b|_)'), ('(?:\b|_)National Institute on Drug Abuse(?:\b|_)'), ('(?:\b|_)National Institute of Environmental Health Sciences(?:\b|_)'), ('(?:\b|_)National Institute of General Medical Sciences(?:\b|_)'), ('(?:\b|_)National Institute on Minority Health and Health Disparities(?:\b|_)'), ('(?:\b|_)National Institute of Neurological Disorders and Stroke(?:\b|_)'), ('(?:\b|_)National Institute of Nursing Research(?:\b|_)'), ('(?:\b|_)National Library of Medicine(?:\b|_)'), ('(?:\b|_)Center for Information Technology(?:\b|_)'), ('(?:\b|_)Center for Scientific Review(?:\b|_)'), ('(?:\b|_)Fogarty International Center(?:\b|_)'), ('(?:\b|_)National Center for Advancing Translational Sciences(?:\b|_)'), ('(?:\b|_)National Center for Complementary and Integrative Health(?:\b|_)'), ('(?:\b|_)Clinical Center(?:\b|_)'), ('(?:\b|_)Dietary Supplements(?:\b|_)'), ('(?:\b|_)National Eye Institute(?:\b|_)'), ('(?:\b|_)The National Institute of Mental Health(?:\b|_)');

DROP table if exists nihpositives;
CREATE TABLE nihpositives(word);
INSERT INTO nihpositives VALUES
('\bnumber\b'), ('\bresearch\b'), ('\baward\b'), ('\b[Gg]rant[s]?\b'), ('\bHealth\b'), ('\b[Aa]ward\b'), ('\b(?:[Ss]upported|[Ff]unded) (?:by|from)\b');

DROP table if exists nihnegatives;
CREATE TABLE nihnegatives(word);
INSERT INTO nihnegatives VALUES
('\b1000 Genomes Project\b'), ('\bSwedish\b'), ('\bFinland\b'), ('\bFinnish\b'), ('\bSpain\b'), ('\bSpanish\b'), ('\bUK\b'), ('\b[GTACU]{8,}\b'), ('\b[Ee]. coli\b'), ('\b[Pp]lasmids\b'), ('\b[Cc]orporis\b'), ('https?://www\.'), ('\b[Pp]rotein\b'), ('\b[Ww]ellcome [Tt]rust\b'), ('\bde la [Rr]echerche\b'), ('\bLos Angeles\b'), ('\bFrance\b'), ('\bANR\b'), ('\bFAPESP\b'), ('\bCIRM\b'), ('\bAust(?:ralian?)?\b');
