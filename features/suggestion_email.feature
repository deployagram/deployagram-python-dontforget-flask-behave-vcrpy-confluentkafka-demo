Feature: DontForget emails a reader about each suggestion on the topic

  Scenario: a suggestion on the topic is emailed to its reader
    Given DontForget is reading the suggestions topic
    When a suggestion for "test@deployagram.com" is published to the topic
    Then the Emailer is called once, with the email for "test@deployagram.com"
