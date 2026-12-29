"""Formatting functions for Kazakhstan 1996."""
import pandas as pd

# Question 9 of the family questionnaire (form page 4; page 9 of hhq01.pdf).
# Keys: the file's own value labels, which are cut to eight characters.
# Comments: the printed code and text.
QUESTION_9 = {
    'husband/': 'Spouse',                    # 01 husband / wife
    'father/m': 'Father/Mother',             # 02 father / mother
    'stepfath': 'Stepfather/Stepmother',     # 03 stepfather / stepmother
    'son/daug': 'Son/Daughter',              # 04 son / daughter
    'stepson/': 'Stepson/Stepdaughter',      # 05 stepson / stepdaughter
    'brother/': 'Brother/Sister',            # 06 brother / sister
    'stepbrot': 'Stepbrother/Stepsister',    # 07 stepbrother / stepsister
    'grandfat': 'Grandfather/Grandmother',   # 08 grandfather/grandmother
    'grandson': 'Grandson/Granddaughter',    # 09 grandson / granddaughter
    'nephew/n': 'Nephew/Niece',              # 10 nephew / niece
    'father-i': 'Father/Mother-In-Law',      # 11 father-in-law/mother-in-law
    'son-in-l': 'Son/Daughter-In-Law',       # 12 son-in-law/daughter-in-law
    'other re': 'Other relative',            # 13 other relatives
    'nurse, a': 'Servant',                   # 14 nurse, assistant girl
    'other pe': 'Other non-relative',        # 15 other people, not relatives
}


def Relationship(row):
    """This person's relationship to the head, as answered in question 9.

    Every person's line carries the answers of the whole household:
    ``a09_01NN`` is what person NN is to person 1, and person 1 is the head in
    all 1,996 households.  No answer, or the unlabelled -4, is missing.
    """
    person = int(row['personnr'])
    if person == 1:
        return 'Head'
    answer = row[f'a09_01{person:02d}']
    if pd.isna(answer) or str(answer) in ('-4', '-4.0'):
        return pd.NA
    return QUESTION_9[str(answer)]
